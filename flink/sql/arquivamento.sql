-- Job `arquivamento`: todo evento validado em Parquet, por tabela e dia simulado.
-- GERADO por `make contratos-gerar` (flink/contratos.py) a partir de contracts/valido/: não edite.
--
-- Destino `${ARQUIVO_DESTINO}/historico/cdc/<tabela>/data=AAAA-MM-DD/` (o ADLS, container
-- bronze, com OAuth do service principal do Flink; nos testes, `file://` por `ARQUIVO_URI`).
-- Parquet com snappy, arquivos fechados a cada checkpoint (exatamente uma vez) e `_SUCCESS` na
-- partição 2 min depois. As colunas são as do contrato validado mais `sessao_id`, o horário de
-- início do job, para o caminho analítico separar o retrato repetido de cada sessão.

CREATE TABLE fonte_cliente (
  cliente_id      BIGINT,
  cpf             STRING,
  nome            STRING,
  data_nascimento DATE,
  uf              STRING,
  municipio       STRING,
  renda_mensal    DECIMAL(12, 2),
  score_bureau    INT,
  criado_em       TIMESTAMP(3),
  atualizado_em   TIMESTAMP(3),
  op              STRING,
  lsn             BIGINT,
  tx_id           BIGINT,
  commit_em       TIMESTAMP(3),
  dia_simulado    DATE,
  origem_topico   STRING,
  origem_particao INT,
  origem_offset   BIGINT,
  contrato_versao INT,
  WATERMARK FOR commit_em AS commit_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.cliente',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-arquivamento',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

CREATE TABLE arquivo_cliente (
  cliente_id      BIGINT,
  cpf             STRING,
  nome            STRING,
  data_nascimento DATE,
  uf              STRING,
  municipio       STRING,
  renda_mensal    DECIMAL(12, 2),
  score_bureau    INT,
  criado_em       TIMESTAMP(3),
  atualizado_em   TIMESTAMP(3),
  op              STRING,
  lsn             BIGINT,
  tx_id           BIGINT,
  commit_em       TIMESTAMP(3),
  dia_simulado    DATE,
  origem_topico   STRING,
  origem_particao INT,
  origem_offset   BIGINT,
  contrato_versao INT,
  sessao_id       STRING,
  data            STRING
) PARTITIONED BY (data) WITH (
  'connector' = 'filesystem',
  'path' = '${ARQUIVO_DESTINO}/historico/cdc/cliente',
  'format' = 'parquet',
  'parquet.compression' = 'SNAPPY',
  'sink.partition-commit.trigger' = 'process-time',
  'sink.partition-commit.delay' = '2 min',
  'sink.partition-commit.policy.kind' = 'success-file'
);

INSERT INTO arquivo_cliente
SELECT cliente_id, cpf, nome, data_nascimento, uf, municipio, renda_mensal, score_bureau, criado_em, atualizado_em, op, lsn, tx_id, commit_em, dia_simulado, origem_topico, origem_particao, origem_offset, contrato_versao,
  '${SESSAO_ID}' AS sessao_id, CAST(dia_simulado AS STRING) AS data
FROM fonte_cliente;

CREATE TABLE fonte_proposta (
  proposta_id      BIGINT,
  cliente_id       BIGINT,
  produto_id       INT,
  dispositivo_id   STRING,
  canal            STRING,
  valor_solicitado DECIMAL(12, 2),
  prazo_meses      INT,
  status           STRING,
  motivo_recusa    STRING,
  criado_em        TIMESTAMP(3),
  decidido_em      TIMESTAMP(3),
  versao_politica  STRING,
  op               STRING,
  lsn              BIGINT,
  tx_id            BIGINT,
  commit_em        TIMESTAMP(3),
  dia_simulado     DATE,
  origem_topico    STRING,
  origem_particao  INT,
  origem_offset    BIGINT,
  contrato_versao  INT,
  WATERMARK FOR commit_em AS commit_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.proposta',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-arquivamento',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

CREATE TABLE arquivo_proposta (
  proposta_id      BIGINT,
  cliente_id       BIGINT,
  produto_id       INT,
  dispositivo_id   STRING,
  canal            STRING,
  valor_solicitado DECIMAL(12, 2),
  prazo_meses      INT,
  status           STRING,
  motivo_recusa    STRING,
  criado_em        TIMESTAMP(3),
  decidido_em      TIMESTAMP(3),
  versao_politica  STRING,
  op               STRING,
  lsn              BIGINT,
  tx_id            BIGINT,
  commit_em        TIMESTAMP(3),
  dia_simulado     DATE,
  origem_topico    STRING,
  origem_particao  INT,
  origem_offset    BIGINT,
  contrato_versao  INT,
  sessao_id        STRING,
  data             STRING
) PARTITIONED BY (data) WITH (
  'connector' = 'filesystem',
  'path' = '${ARQUIVO_DESTINO}/historico/cdc/proposta',
  'format' = 'parquet',
  'parquet.compression' = 'SNAPPY',
  'sink.partition-commit.trigger' = 'process-time',
  'sink.partition-commit.delay' = '2 min',
  'sink.partition-commit.policy.kind' = 'success-file'
);

INSERT INTO arquivo_proposta
SELECT proposta_id, cliente_id, produto_id, dispositivo_id, canal, valor_solicitado, prazo_meses, status, motivo_recusa, criado_em, decidido_em, versao_politica, op, lsn, tx_id, commit_em, dia_simulado, origem_topico, origem_particao, origem_offset, contrato_versao,
  '${SESSAO_ID}' AS sessao_id, CAST(dia_simulado AS STRING) AS data
FROM fonte_proposta;

CREATE TABLE fonte_contrato (
  contrato_id       BIGINT,
  proposta_id       BIGINT,
  cliente_id        BIGINT,
  produto_id        INT,
  valor_principal   DECIMAL(12, 2),
  taxa_juros_mensal DECIMAL(6, 4),
  prazo_meses       INT,
  data_contratacao  DATE,
  saldo_devedor     DECIMAL(12, 2),
  status            STRING,
  atualizado_em     TIMESTAMP(3),
  op                STRING,
  lsn               BIGINT,
  tx_id             BIGINT,
  commit_em         TIMESTAMP(3),
  dia_simulado      DATE,
  origem_topico     STRING,
  origem_particao   INT,
  origem_offset     BIGINT,
  contrato_versao   INT,
  WATERMARK FOR commit_em AS commit_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.contrato',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-arquivamento',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

CREATE TABLE arquivo_contrato (
  contrato_id       BIGINT,
  proposta_id       BIGINT,
  cliente_id        BIGINT,
  produto_id        INT,
  valor_principal   DECIMAL(12, 2),
  taxa_juros_mensal DECIMAL(6, 4),
  prazo_meses       INT,
  data_contratacao  DATE,
  saldo_devedor     DECIMAL(12, 2),
  status            STRING,
  atualizado_em     TIMESTAMP(3),
  op                STRING,
  lsn               BIGINT,
  tx_id             BIGINT,
  commit_em         TIMESTAMP(3),
  dia_simulado      DATE,
  origem_topico     STRING,
  origem_particao   INT,
  origem_offset     BIGINT,
  contrato_versao   INT,
  sessao_id         STRING,
  data              STRING
) PARTITIONED BY (data) WITH (
  'connector' = 'filesystem',
  'path' = '${ARQUIVO_DESTINO}/historico/cdc/contrato',
  'format' = 'parquet',
  'parquet.compression' = 'SNAPPY',
  'sink.partition-commit.trigger' = 'process-time',
  'sink.partition-commit.delay' = '2 min',
  'sink.partition-commit.policy.kind' = 'success-file'
);

INSERT INTO arquivo_contrato
SELECT contrato_id, proposta_id, cliente_id, produto_id, valor_principal, taxa_juros_mensal, prazo_meses, data_contratacao, saldo_devedor, status, atualizado_em, op, lsn, tx_id, commit_em, dia_simulado, origem_topico, origem_particao, origem_offset, contrato_versao,
  '${SESSAO_ID}' AS sessao_id, CAST(dia_simulado AS STRING) AS data
FROM fonte_contrato;

CREATE TABLE fonte_parcela (
  parcela_id      BIGINT,
  contrato_id     BIGINT,
  numero          INT,
  data_vencimento DATE,
  valor_parcela   DECIMAL(12, 2),
  valor_pago      DECIMAL(12, 2),
  status          STRING,
  data_pagamento  DATE,
  op              STRING,
  lsn             BIGINT,
  tx_id           BIGINT,
  commit_em       TIMESTAMP(3),
  dia_simulado    DATE,
  origem_topico   STRING,
  origem_particao INT,
  origem_offset   BIGINT,
  contrato_versao INT,
  WATERMARK FOR commit_em AS commit_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.parcela',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-arquivamento',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

CREATE TABLE arquivo_parcela (
  parcela_id      BIGINT,
  contrato_id     BIGINT,
  numero          INT,
  data_vencimento DATE,
  valor_parcela   DECIMAL(12, 2),
  valor_pago      DECIMAL(12, 2),
  status          STRING,
  data_pagamento  DATE,
  op              STRING,
  lsn             BIGINT,
  tx_id           BIGINT,
  commit_em       TIMESTAMP(3),
  dia_simulado    DATE,
  origem_topico   STRING,
  origem_particao INT,
  origem_offset   BIGINT,
  contrato_versao INT,
  sessao_id       STRING,
  data            STRING
) PARTITIONED BY (data) WITH (
  'connector' = 'filesystem',
  'path' = '${ARQUIVO_DESTINO}/historico/cdc/parcela',
  'format' = 'parquet',
  'parquet.compression' = 'SNAPPY',
  'sink.partition-commit.trigger' = 'process-time',
  'sink.partition-commit.delay' = '2 min',
  'sink.partition-commit.policy.kind' = 'success-file'
);

INSERT INTO arquivo_parcela
SELECT parcela_id, contrato_id, numero, data_vencimento, valor_parcela, valor_pago, status, data_pagamento, op, lsn, tx_id, commit_em, dia_simulado, origem_topico, origem_particao, origem_offset, contrato_versao,
  '${SESSAO_ID}' AS sessao_id, CAST(dia_simulado AS STRING) AS data
FROM fonte_parcela;

CREATE TABLE fonte_pagamento (
  pagamento_id    BIGINT,
  parcela_id      BIGINT,
  valor           DECIMAL(12, 2),
  meio            STRING,
  idempotency_key STRING,
  pago_em         TIMESTAMP(3),
  op              STRING,
  lsn             BIGINT,
  tx_id           BIGINT,
  commit_em       TIMESTAMP(3),
  dia_simulado    DATE,
  origem_topico   STRING,
  origem_particao INT,
  origem_offset   BIGINT,
  contrato_versao INT,
  WATERMARK FOR commit_em AS commit_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.pagamento',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-arquivamento',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

CREATE TABLE arquivo_pagamento (
  pagamento_id    BIGINT,
  parcela_id      BIGINT,
  valor           DECIMAL(12, 2),
  meio            STRING,
  idempotency_key STRING,
  pago_em         TIMESTAMP(3),
  op              STRING,
  lsn             BIGINT,
  tx_id           BIGINT,
  commit_em       TIMESTAMP(3),
  dia_simulado    DATE,
  origem_topico   STRING,
  origem_particao INT,
  origem_offset   BIGINT,
  contrato_versao INT,
  sessao_id       STRING,
  data            STRING
) PARTITIONED BY (data) WITH (
  'connector' = 'filesystem',
  'path' = '${ARQUIVO_DESTINO}/historico/cdc/pagamento',
  'format' = 'parquet',
  'parquet.compression' = 'SNAPPY',
  'sink.partition-commit.trigger' = 'process-time',
  'sink.partition-commit.delay' = '2 min',
  'sink.partition-commit.policy.kind' = 'success-file'
);

INSERT INTO arquivo_pagamento
SELECT pagamento_id, parcela_id, valor, meio, idempotency_key, pago_em, op, lsn, tx_id, commit_em, dia_simulado, origem_topico, origem_particao, origem_offset, contrato_versao,
  '${SESSAO_ID}' AS sessao_id, CAST(dia_simulado AS STRING) AS data
FROM fonte_pagamento;

CREATE TABLE fonte_calendario_operacional (
  data_referencia DATE,
  fechado_em      TIMESTAMP(3),
  op              STRING,
  lsn             BIGINT,
  tx_id           BIGINT,
  commit_em       TIMESTAMP(3),
  dia_simulado    DATE,
  origem_topico   STRING,
  origem_particao INT,
  origem_offset   BIGINT,
  contrato_versao INT,
  WATERMARK FOR commit_em AS commit_em - INTERVAL '${watermark.atraso_s}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.calendario_operacional',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'flink-arquivamento',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${REGISTRO_SCHEMAS}'
);

CREATE TABLE arquivo_calendario_operacional (
  data_referencia DATE,
  fechado_em      TIMESTAMP(3),
  op              STRING,
  lsn             BIGINT,
  tx_id           BIGINT,
  commit_em       TIMESTAMP(3),
  dia_simulado    DATE,
  origem_topico   STRING,
  origem_particao INT,
  origem_offset   BIGINT,
  contrato_versao INT,
  sessao_id       STRING,
  data            STRING
) PARTITIONED BY (data) WITH (
  'connector' = 'filesystem',
  'path' = '${ARQUIVO_DESTINO}/historico/cdc/calendario_operacional',
  'format' = 'parquet',
  'parquet.compression' = 'SNAPPY',
  'sink.partition-commit.trigger' = 'process-time',
  'sink.partition-commit.delay' = '2 min',
  'sink.partition-commit.policy.kind' = 'success-file'
);

INSERT INTO arquivo_calendario_operacional
SELECT data_referencia, fechado_em, op, lsn, tx_id, commit_em, dia_simulado, origem_topico, origem_particao, origem_offset, contrato_versao,
  '${SESSAO_ID}' AS sessao_id, CAST(dia_simulado AS STRING) AS data
FROM fonte_calendario_operacional;
