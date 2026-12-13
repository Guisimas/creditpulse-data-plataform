-- Fase 2: tabelas operacionais da captura, fora do core e sem dado de negócio.
--   sonda_latencia: linhas de marcação para medir commit -> tópico com um relógio só (research C5).
--   batimento: uma linha que o conector atualiza a cada 10 s para o slot avançar (research C6).

CREATE SCHEMA monitoramento;

CREATE TABLE monitoramento.sonda_latencia (
    sonda_id    BIGINT      GENERATED ALWAYS AS IDENTITY,
    execucao_id UUID        NOT NULL,
    enviada_em  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pk_sonda_latencia PRIMARY KEY (sonda_id)
);

CREATE TABLE monitoramento.batimento (
    id        SMALLINT    NOT NULL,
    batido_em TIMESTAMPTZ NOT NULL,
    CONSTRAINT pk_batimento PRIMARY KEY (id),
    CONSTRAINT ck_batimento_unico CHECK (id = 1)
);

ALTER PUBLICATION creditpulse_pub ADD TABLE
    monitoramento.sonda_latencia,
    monitoramento.batimento;

GRANT USAGE ON SCHEMA monitoramento TO debezium, simulador;

-- Captura: lê a sonda (retrato e streaming) e grava só no batimento (FR-003).
GRANT SELECT ON monitoramento.sonda_latencia TO debezium;
GRANT SELECT, INSERT, UPDATE ON monitoramento.batimento TO debezium;

-- Sonda: o processo de medição usa o papel simulador e só insere.
GRANT INSERT ON monitoramento.sonda_latencia TO simulador;
GRANT USAGE ON SEQUENCE monitoramento.sonda_latencia_sonda_id_seq TO simulador;
