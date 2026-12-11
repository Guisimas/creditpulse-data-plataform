-- Tabelas de apoio do simulador, fora do core e fora da publicação (não geram eventos de CDC).

CREATE SCHEMA IF NOT EXISTS simulador;

-- Identifica a carga presente no banco: a retomada só é aceita com a mesma semente e
-- configuração (FR-027).
CREATE TABLE simulador.execucao (
    id          SMALLINT    NOT NULL DEFAULT 1,
    semente     BIGINT      NOT NULL,
    hash_config CHAR(64)    NOT NULL,
    data_inicio DATE        NOT NULL,
    iniciada_em TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pk_execucao PRIMARY KEY (id),
    CONSTRAINT ck_execucao_unica CHECK (id = 1)
);

-- Ponto de controle do modo ao vivo, gravado na mesma transação de cada operação (FR-026).
CREATE TABLE simulador.progresso (
    data_referencia     DATE        NOT NULL,
    operacoes_aplicadas INTEGER     NOT NULL DEFAULT 0,
    atualizado_em       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pk_progresso PRIMARY KEY (data_referencia)
);

GRANT USAGE ON SCHEMA simulador TO simulador;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA simulador TO simulador;
ALTER DEFAULT PRIVILEGES IN SCHEMA simulador
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO simulador;
