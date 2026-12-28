-- Job `carteira`: carteira por modalidade e UF e features do cliente, a partir do
-- changelog da posição (`interno.posicao_contrato`, upsert) e de `valido.core.{cliente,proposta}`.
-- Variáveis (dólar e chaves): flink/config/regras.toml e o ambiente (ExecutorSql). Convenção dos testes:
-- as fontes são `CREATE TABLE`, a lógica são `CREATE TEMPORARY VIEW` e as saídas, `INSERT`.

CREATE TABLE posicao (
  contrato_id BIGINT,
  cliente_id BIGINT,
  modalidade STRING,
  uf STRING,
  safra STRING,
  saldo_devedor DECIMAL(12, 2),
  dias_atraso INT,
  faixa_atraso STRING,
  provisao_estimada DECIMAL(12, 2),
  status STRING,
  data_referencia DATE,
  lsn BIGINT,
  qtd_parcelas_abertas_valor DECIMAL(14, 2),
  commit_em TIMESTAMP(3),
  PRIMARY KEY (contrato_id) NOT ENFORCED,
  WATERMARK FOR commit_em AS commit_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'interno.posicao_contrato',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-carteira',
  'key.format' = 'avro-confluent',
  'key.avro-confluent.url' = '${REGISTRO_SCHEMAS}',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '${REGISTRO_SCHEMAS}',
  'value.fields-include' = 'ALL'
);

CREATE TABLE cliente (
  cliente_id BIGINT,
  renda_mensal DECIMAL(12, 2),
  op STRING,
  commit_em TIMESTAMP(3),
  WATERMARK FOR commit_em AS commit_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.cliente',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-carteira',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

CREATE TABLE proposta (
  proposta_id BIGINT,
  cliente_id BIGINT,
  op STRING,
  criado_em TIMESTAMP(3),
  WATERMARK FOR criado_em AS criado_em - INTERVAL '${watermark.proposta_atraso_min}' MINUTE(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.proposta',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-carteira',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

-- Carteira: só contratos ativos. Um segmento que fica sem contrato ativo recebe a
-- retração, e o sink JDBC apaga a linha.
CREATE TEMPORARY VIEW carteira_calc AS
SELECT
  modalidade,
  uf,
  qtd_contratos,
  saldo_total,
  saldo_em_dia,
  saldo_1_30,
  saldo_31_60,
  saldo_61_90,
  saldo_mais_90,
  CAST(CASE WHEN saldo_total = 0 THEN 0
       ELSE (saldo_31_60 + saldo_61_90 + saldo_mais_90) / saldo_total END AS DECIMAL(7, 4)) AS over30_pct,
  CAST(CASE WHEN saldo_total = 0 THEN 0
       ELSE saldo_mais_90 / saldo_total END AS DECIMAL(7, 4)) AS over90_pct,
  provisao_total
FROM (
  SELECT
    modalidade,
    uf,
    CAST(COUNT(*) AS INT) AS qtd_contratos,
    CAST(SUM(saldo_devedor) AS DECIMAL(14, 2)) AS saldo_total,
    CAST(SUM(CASE WHEN faixa_atraso = 'em_dia' THEN saldo_devedor ELSE 0 END) AS DECIMAL(14, 2)) AS saldo_em_dia,
    CAST(SUM(CASE WHEN faixa_atraso = '1_30' THEN saldo_devedor ELSE 0 END) AS DECIMAL(14, 2)) AS saldo_1_30,
    CAST(SUM(CASE WHEN faixa_atraso = '31_60' THEN saldo_devedor ELSE 0 END) AS DECIMAL(14, 2)) AS saldo_31_60,
    CAST(SUM(CASE WHEN faixa_atraso = '61_90' THEN saldo_devedor ELSE 0 END) AS DECIMAL(14, 2)) AS saldo_61_90,
    CAST(SUM(CASE WHEN faixa_atraso = 'mais_90' THEN saldo_devedor ELSE 0 END) AS DECIMAL(14, 2)) AS saldo_mais_90,
    CAST(SUM(provisao_estimada) AS DECIMAL(14, 2)) AS provisao_total
  FROM posicao
  WHERE status = 'ativo'
  GROUP BY modalidade, uf
);

-- Renda mais recente de cada cliente.
CREATE TEMPORARY VIEW cliente_atual AS
SELECT cliente_id, renda_mensal
FROM (
  SELECT cliente_id, renda_mensal, op,
         ROW_NUMBER() OVER (PARTITION BY cliente_id ORDER BY commit_em DESC) AS ordem
  FROM cliente
)
WHERE ordem = 1 AND op <> 'd';

CREATE TEMPORARY VIEW posicao_por_cliente AS
SELECT
  cliente_id,
  MAX(dias_atraso) AS dias_atraso_max,
  CAST(SUM(saldo_devedor) AS DECIMAL(14, 2)) AS saldo_total,
  CAST(SUM(qtd_parcelas_abertas_valor) AS DECIMAL(14, 2)) AS abertas_valor
FROM posicao
WHERE status = 'ativo'
GROUP BY cliente_id;

-- Propostas do cliente nas 24 h simuladas até a mais recente (janela OVER sobre `criado_em`). O
-- DISTINCT descarta a proposta entregue duas vezes depois de uma falha.
CREATE TEMPORARY VIEW propostas_24h AS
SELECT cliente_id, qtd_propostas_24h
FROM (
  SELECT cliente_id, qtd_propostas_24h,
         ROW_NUMBER() OVER (PARTITION BY cliente_id ORDER BY criado_em DESC) AS ordem
  FROM (
    SELECT cliente_id, criado_em,
           CAST(COUNT(DISTINCT proposta_id) OVER (
             PARTITION BY cliente_id ORDER BY criado_em
             RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) AS INT) AS qtd_propostas_24h
    FROM proposta
    WHERE op IN ('c', 'r')
  )
)
WHERE ordem = 1;

CREATE TEMPORARY VIEW cliente_features_calc AS
SELECT
  c.cliente_id,
  COALESCE(p.dias_atraso_max, 0) AS dias_atraso_max,
  COALESCE(q.qtd_propostas_24h, 0) AS qtd_propostas_24h,
  CAST(CASE WHEN c.renda_mensal IS NULL OR c.renda_mensal = 0 THEN 0
       ELSE COALESCE(p.abertas_valor, 0) / c.renda_mensal END AS DECIMAL(7, 4)) AS comprometimento_renda,
  CAST(COALESCE(p.saldo_total, 0) AS DECIMAL(14, 2)) AS saldo_total
FROM cliente_atual AS c
LEFT JOIN posicao_por_cliente AS p ON p.cliente_id = c.cliente_id
LEFT JOIN propostas_24h AS q ON q.cliente_id = c.cliente_id;

-- Saídas: upsert no serving pelo `flink_writer`, sem `atualizado_em` (preenchido pelo banco).
CREATE TABLE serving_posicao_carteira (
  modalidade STRING,
  uf STRING,
  qtd_contratos INT,
  saldo_total DECIMAL(14, 2),
  saldo_em_dia DECIMAL(14, 2),
  saldo_1_30 DECIMAL(14, 2),
  saldo_31_60 DECIMAL(14, 2),
  saldo_61_90 DECIMAL(14, 2),
  saldo_mais_90 DECIMAL(14, 2),
  over30_pct DECIMAL(7, 4),
  over90_pct DECIMAL(7, 4),
  provisao_total DECIMAL(14, 2),
  PRIMARY KEY (modalidade, uf) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = '${JDBC_URL_SERVING}',
  'table-name' = 'serving.posicao_carteira',
  'username' = '${PG_FLINK_USUARIO}',
  'password' = '${PG_FLINK_SENHA}',
  'sink.buffer-flush.max-rows' = '500',
  'sink.buffer-flush.interval' = '1s',
  'sink.max-retries' = '5'
);

CREATE TABLE serving_cliente_features (
  cliente_id BIGINT,
  dias_atraso_max INT,
  qtd_propostas_24h INT,
  comprometimento_renda DECIMAL(7, 4),
  saldo_total DECIMAL(14, 2),
  PRIMARY KEY (cliente_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = '${JDBC_URL_SERVING}',
  'table-name' = 'serving.cliente_features',
  'username' = '${PG_FLINK_USUARIO}',
  'password' = '${PG_FLINK_SENHA}',
  'sink.buffer-flush.max-rows' = '500',
  'sink.buffer-flush.interval' = '1s',
  'sink.max-retries' = '5'
);

INSERT INTO serving_posicao_carteira SELECT * FROM carteira_calc;

INSERT INTO serving_cliente_features SELECT * FROM cliente_features_calc;
