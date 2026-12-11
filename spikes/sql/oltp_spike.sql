-- Banco `oltp`: tabela de teste da V3, publicação e usuário de replicação com menor privilégio
-- (FR-011, research R6). `{senha}` é preenchido pelo `make seed-spike`.

CREATE SCHEMA IF NOT EXISTS spike;

CREATE TABLE IF NOT EXISTS spike.teste_cdc (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    valor          NUMERIC(12, 2) NOT NULL CHECK (valor > 0),
    status         VARCHAR(15) NOT NULL CHECK (status IN ('aberta', 'paga')),
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- O `before` do update precisa vir completo (SC-005).
ALTER TABLE spike.teste_cdc REPLICA IDENTITY FULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'debezium_spike') THEN
        CREATE ROLE debezium_spike LOGIN REPLICATION;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'spike_pub') THEN
        CREATE PUBLICATION spike_pub FOR TABLE spike.teste_cdc;
    END IF;
END
$$;

ALTER ROLE debezium_spike WITH LOGIN REPLICATION PASSWORD {senha};

GRANT CONNECT ON DATABASE oltp TO debezium_spike;
GRANT USAGE ON SCHEMA spike TO debezium_spike;
GRANT SELECT ON ALL TABLES IN SCHEMA spike TO debezium_spike;
