-- Job `velocity`: rajada de propostas por CPF e por dispositivo, só ao vivo.
--
-- Janelas HOP de `velocity.janela_minutos` com passo de `velocity.passo_minutos` sobre `criado_em`
-- (tempo simulado). Uma janela dispara com `velocity.limite` ou mais propostas. As janelas que
-- disparam para a mesma entidade formam um episódio (SESSION com intervalo do tamanho da janela),
-- e cada episódio gera um único alerta, com `alerta_id` sobre
-- `VELOCITY_CHECK|cpf:<cliente_id>|<início do episódio>` (nunca sobre o CPF) ou
-- `VELOCITY_CHECK|dispositivo:<dispositivo_id>|<início do episódio>`.
--
-- O CPF mascarado entra depois das janelas, por um join com a primeira versão de cada cliente: os
-- dois lados só recebem inserções, então o resultado também. (O `criado_em` do cliente é o relógio
-- real do banco, não o simulado, e por isso não serve de tempo de evento para um join temporal.)
--
-- Saída: as visões `alertas_validos` e `alertas_invalidos`, ligadas pelo executor a
-- `credito.alerta.v1` (transacional) e à `dlq.dominio`.

SET 'table.exec.state.ttl' = '1 d';

CREATE TABLE proposta (
  proposta_id BIGINT,
  cliente_id BIGINT,
  dispositivo_id STRING,
  op STRING,
  criado_em TIMESTAMP(3),
  WATERMARK FOR criado_em AS criado_em - INTERVAL '${watermark.proposta_atraso_min}' MINUTE(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.proposta',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-velocity',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

CREATE TABLE cliente (
  cliente_id BIGINT,
  cpf STRING,
  op STRING,
  pt AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.cliente',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-velocity',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

-- Só inserções ao vivo: o retrato (op = r) não alerta. O `proposta_id` vai junto porque, depois de
-- uma falha, o mesmo evento pode chegar duas vezes: a janela conta propostas, não mensagens.
CREATE TEMPORARY VIEW propostas_ao_vivo AS
SELECT 'cpf:' || CAST(cliente_id AS STRING) AS entidade, 'cpf' AS entidade_tipo,
  CAST(cliente_id AS STRING) AS chave, proposta_id, criado_em
FROM proposta WHERE op = 'c'
UNION ALL
SELECT 'dispositivo:' || dispositivo_id AS entidade, 'dispositivo' AS entidade_tipo,
  dispositivo_id AS chave, proposta_id, criado_em
FROM proposta WHERE op = 'c' AND dispositivo_id IS NOT NULL;

CREATE TEMPORARY VIEW janelas_disparadas AS
SELECT entidade, entidade_tipo, chave, window_start AS janela_inicio, window_end AS janela_fim,
  window_time AS janela_tempo, COUNT(DISTINCT proposta_id) AS qtd
FROM TABLE(HOP(TABLE propostas_ao_vivo, DESCRIPTOR(criado_em),
  INTERVAL '${velocity.passo_minutos}' MINUTE, INTERVAL '${velocity.janela_minutos}' MINUTE))
GROUP BY entidade, entidade_tipo, chave, window_start, window_end, window_time
HAVING COUNT(DISTINCT proposta_id) >= ${velocity.limite};

-- Um episódio: janelas disparadas contíguas da mesma entidade.
CREATE TEMPORARY VIEW episodios AS
SELECT entidade, entidade_tipo, chave, MIN(janela_inicio) AS inicio, MAX(janela_fim) AS fim,
  MAX(qtd) AS qtd
FROM janelas_disparadas
GROUP BY entidade, entidade_tipo, chave,
  SESSION(janela_tempo, INTERVAL '${velocity.janela_minutos}' MINUTE);

CREATE TEMPORARY VIEW cliente_primeiro AS
SELECT cliente_id, cpf FROM (
  SELECT cliente_id, cpf, ROW_NUMBER() OVER (PARTITION BY cliente_id ORDER BY pt ASC) AS rn
  FROM cliente WHERE op <> 'd'
) WHERE rn = 1;

CREATE TEMPORARY VIEW alertas_calc AS
SELECT
  alerta_id('VELOCITY_CHECK', 'cpf:' || e.chave, DATE_FORMAT(e.inicio, 'yyyy-MM-dd''T''HH:mm:ss'))
    AS alerta_id,
  'VELOCITY_CHECK' AS tipo,
  CASE WHEN e.qtd >= ${velocity.critico_a_partir_de} THEN 'CRITICO' ELSE 'ATENCAO' END AS severidade,
  'cpf' AS entidade_tipo,
  mascarar_cpf(c.cpf) AS entidade_id,
  CONCAT(CAST(e.qtd AS STRING), ' propostas do mesmo CPF em ${velocity.janela_minutos} min')
    AS descricao,
  MAP['qtd_propostas', CAST(e.qtd AS STRING), 'janela_minutos', '${velocity.janela_minutos}',
      'limite', '${velocity.limite}'] AS metricas,
  'velocity-v1' AS versao_regra,
  e.inicio AS janela_inicio,
  e.fim AS janela_fim,
  e.fim AS detectado_em
FROM episodios e JOIN cliente_primeiro c ON CAST(e.chave AS BIGINT) = c.cliente_id
WHERE e.entidade_tipo = 'cpf'
UNION ALL
SELECT
  alerta_id('VELOCITY_CHECK', 'dispositivo:' || chave, DATE_FORMAT(inicio, 'yyyy-MM-dd''T''HH:mm:ss'))
    AS alerta_id,
  'VELOCITY_CHECK' AS tipo,
  CASE WHEN qtd >= ${velocity.critico_a_partir_de} THEN 'CRITICO' ELSE 'ATENCAO' END AS severidade,
  'dispositivo' AS entidade_tipo,
  chave AS entidade_id,
  CONCAT(CAST(qtd AS STRING), ' propostas do mesmo dispositivo em ${velocity.janela_minutos} min')
    AS descricao,
  MAP['qtd_propostas', CAST(qtd AS STRING), 'janela_minutos', '${velocity.janela_minutos}',
      'limite', '${velocity.limite}'] AS metricas,
  'velocity-v1' AS versao_regra,
  inicio AS janela_inicio,
  fim AS janela_fim,
  fim AS detectado_em
FROM episodios
WHERE entidade_tipo = 'dispositivo';

-- A mesma emissão não se repete (retomada): deduplicação por alerta_id, estado com TTL de 1 dia.
CREATE TEMPORARY VIEW alertas_unicos AS
SELECT alerta_id, tipo, severidade, entidade_tipo, entidade_id, descricao, metricas, versao_regra,
  janela_inicio, janela_fim, detectado_em
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY alerta_id ORDER BY pt ASC) AS rn
  FROM (SELECT *, PROCTIME() AS pt FROM alertas_calc)
) WHERE rn = 1;

-- Validação de domínio antes do sink.
CREATE TEMPORARY VIEW alertas_checados AS
SELECT *,
  CASE
    WHEN tipo IS NULL OR tipo NOT IN ('FAIXA_ATRASO', 'VELOCITY_CHECK', 'CONCENTRACAO')
      THEN 'tipo fora do enum'
    WHEN severidade IS NULL OR severidade NOT IN ('INFO', 'ATENCAO', 'CRITICO')
      THEN 'severidade fora do enum'
    WHEN entidade_tipo IS NULL OR entidade_tipo NOT IN ('contrato', 'cpf', 'dispositivo', 'segmento')
      THEN 'entidade_tipo fora do enum'
    WHEN alerta_id IS NULL OR entidade_id IS NULL OR descricao IS NULL OR versao_regra IS NULL
      OR detectado_em IS NULL
      THEN 'campo obrigatório nulo'
    WHEN entidade_tipo = 'cpf' AND NOT REGEXP(entidade_id, '^\*\*\*\.([0-9]{3}|\*{3})\.([0-9]{3}|\*{3})-\*\*$')
      THEN 'cpf sem máscara'
    ELSE CAST(NULL AS STRING)
  END AS erro
FROM alertas_unicos;

CREATE TEMPORARY VIEW alertas_validos AS
SELECT alerta_id, tipo, severidade, entidade_tipo, entidade_id, descricao, metricas, versao_regra,
  janela_inicio, janela_fim, detectado_em
FROM alertas_checados WHERE erro IS NULL;

CREATE TEMPORARY VIEW alertas_invalidos AS
SELECT alerta_id, tipo, severidade, entidade_tipo, entidade_id, descricao, metricas, versao_regra,
  janela_inicio, janela_fim, detectado_em, erro
FROM alertas_checados WHERE erro IS NOT NULL;
