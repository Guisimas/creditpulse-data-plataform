-- Job `teste_dominio`: exercita o desvio para a `dlq.dominio`. Só sobe com
-- `teste_dominio.ativo = true` em `flink/config/regras.toml` (desligado por padrão).
--
-- A cada dia fechado ao vivo do calendário operacional, gera um alerta com `severidade` fora do
-- enum do contrato `credito.alerta.v1`. A visão de validação (o mesmo padrão dos produtores
-- SQL) separa as linhas: `alertas_validos` vai para `credito.alerta.v1` e
-- `alertas_invalidos` vai, como JSON, para a `dlq.dominio` com `dlq.regra = DOMINIO`. Os dois
-- sinks são ligados pelo executor (`ExecutorSql.anexarAlertas`). O job nunca falha por isso.

CREATE TABLE calendario (
  data_referencia DATE,
  op STRING,
  commit_em TIMESTAMP(3),
  WATERMARK FOR commit_em AS commit_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.calendario_operacional',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-teste_dominio',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

CREATE TEMPORARY VIEW alertas_teste AS
SELECT
  alerta_id('CONCENTRACAO', 'segmento:teste_dominio', CAST(data_referencia AS STRING)) AS alerta_id,
  'CONCENTRACAO' AS tipo,
  'TESTE_INVALIDA' AS severidade,
  'segmento' AS entidade_tipo,
  'teste_dominio' AS entidade_id,
  'alerta de teste do desvio para a dlq.dominio' AS descricao,
  MAP['dia', CAST(data_referencia AS STRING)] AS metricas,
  'teste-dominio-v1' AS versao_regra,
  CAST(NULL AS TIMESTAMP(3)) AS janela_inicio,
  CAST(NULL AS TIMESTAMP(3)) AS janela_fim,
  commit_em AS detectado_em
FROM calendario
WHERE op = 'c';

-- Validação de domínio antes do sink: enums do contrato e obrigatórios não nulos.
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
    ELSE CAST(NULL AS STRING)
  END AS erro
FROM alertas_teste;

CREATE TEMPORARY VIEW alertas_validos AS
SELECT alerta_id, tipo, severidade, entidade_tipo, entidade_id, descricao, metricas, versao_regra,
  janela_inicio, janela_fim, detectado_em
FROM alertas_checados WHERE erro IS NULL;

CREATE TEMPORARY VIEW alertas_invalidos AS
SELECT alerta_id, tipo, severidade, entidade_tipo, entidade_id, descricao, metricas, versao_regra,
  janela_inicio, janela_fim, detectado_em, erro
FROM alertas_checados WHERE erro IS NOT NULL;
