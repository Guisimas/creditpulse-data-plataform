-- Job `espelho`: único escritor de `serving.transicao_faixa` e `serving.alerta`.
-- Copia o que foi publicado nos tópicos de domínio (lidos com read_committed) para as visões de
-- entrada do serving, cujas regras fazem `ON CONFLICT DO NOTHING`: repetir um evento não duplica a
-- linha nem altera `status_envio`. O schema de leitura é o contrato de domínio (os enums só são
-- lidos com o schema do escritor), e as colunas seguem a ordem dos campos do contrato.

-- Com 'avro-confluent.schema', a linha precisa ser exatamente a conversão do contrato (campos sem
-- união com null são NOT NULL); FontesKafkaSqlTest confere.
CREATE TABLE faixa_atraso (
  evento_id STRING NOT NULL,
  contrato_id BIGINT NOT NULL,
  cliente_id BIGINT NOT NULL,
  modalidade STRING NOT NULL,
  uf STRING NOT NULL,
  safra STRING NOT NULL,
  faixa_anterior STRING NOT NULL,
  faixa_nova STRING NOT NULL,
  dias_atraso INT NOT NULL,
  saldo_devedor DECIMAL(12, 2) NOT NULL,
  data_referencia DATE NOT NULL,
  processado_em TIMESTAMP(3) NOT NULL,
  WATERMARK FOR processado_em AS processado_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'credito.contrato.faixa_atraso.v1',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-espelho',
  'properties.isolation.level' = 'read_committed',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}',
  'avro-confluent.schema' = '${contrato.faixa}'
);

CREATE TABLE alerta (
  alerta_id STRING NOT NULL,
  tipo STRING NOT NULL,
  severidade STRING NOT NULL,
  entidade_tipo STRING NOT NULL,
  entidade_id STRING NOT NULL,
  descricao STRING NOT NULL,
  metricas MAP<STRING NOT NULL, STRING NOT NULL> NOT NULL,
  versao_regra STRING NOT NULL,
  janela_inicio TIMESTAMP(3),
  janela_fim TIMESTAMP(3),
  detectado_em TIMESTAMP(3) NOT NULL,
  WATERMARK FOR detectado_em AS detectado_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'credito.alerta.v1',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-espelho',
  'properties.isolation.level' = 'read_committed',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}',
  'avro-confluent.schema' = '${contrato.alerta}'
);

-- Os símbolos Avro da faixa (atraso_1_30…) voltam aos rótulos da faixa (1_30…).
CREATE TEMPORARY VIEW transicao_calc AS
SELECT
  evento_id, contrato_id, cliente_id, modalidade, uf, safra,
  faixa_de(faixa_anterior) AS faixa_anterior,
  faixa_de(faixa_nova) AS faixa_nova,
  dias_atraso, saldo_devedor, data_referencia, processado_em
FROM faixa_atraso;

CREATE TEMPORARY VIEW alerta_calc AS
SELECT
  alerta_id, tipo, severidade, entidade_tipo, entidade_id, descricao,
  json_texto(metricas) AS metricas,
  versao_regra, janela_inicio, janela_fim, detectado_em
FROM alerta;

-- Sinks append nas visões de entrada (o `flink_writer` não tem acesso direto às tabelas). As
-- colunas `status_envio`, `enviado_em` e `gravado_em` ficam com o padrão do banco.
CREATE TABLE serving_transicao (
  evento_id STRING,
  contrato_id BIGINT,
  cliente_id BIGINT,
  modalidade STRING,
  uf STRING,
  safra STRING,
  faixa_anterior STRING,
  faixa_nova STRING,
  dias_atraso INT,
  saldo_devedor DECIMAL(12, 2),
  data_referencia DATE,
  processado_em TIMESTAMP(3)
) WITH (
  'connector' = 'jdbc',
  'url' = '${JDBC_URL_SERVING}',
  'table-name' = 'serving.transicao_entrada',
  'username' = '${PG_FLINK_USUARIO}',
  'password' = '${PG_FLINK_SENHA}',
  'sink.buffer-flush.max-rows' = '500',
  'sink.buffer-flush.interval' = '1s',
  'sink.max-retries' = '5'
);

CREATE TABLE serving_alerta (
  alerta_id STRING,
  tipo STRING,
  severidade STRING,
  entidade_tipo STRING,
  entidade_id STRING,
  descricao STRING,
  metricas STRING,
  versao_regra STRING,
  janela_inicio TIMESTAMP(3),
  janela_fim TIMESTAMP(3),
  detectado_em TIMESTAMP(3)
) WITH (
  'connector' = 'jdbc',
  'url' = '${JDBC_URL_SERVING}',
  'table-name' = 'serving.alerta_entrada',
  'username' = '${PG_FLINK_USUARIO}',
  'password' = '${PG_FLINK_SENHA}',
  'sink.buffer-flush.max-rows' = '500',
  'sink.buffer-flush.interval' = '1s',
  'sink.max-retries' = '5'
);

INSERT INTO serving_transicao SELECT * FROM transicao_calc;

INSERT INTO serving_alerta SELECT * FROM alerta_calc;
