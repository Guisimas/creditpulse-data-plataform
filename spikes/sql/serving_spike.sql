-- Banco `serving`: tabela de teste da V1 e usuário mínimo do Databricks (FR-008, FR-009, FR-011).
-- `{senha}` é preenchido pelo `make seed-spike` com a senha gerada pelo Terraform.

CREATE SCHEMA IF NOT EXISTS spike;

CREATE TABLE IF NOT EXISTS spike.teste_escrita (
    id         UUID PRIMARY KEY,
    valor      NUMERIC(12, 2) NOT NULL CHECK (valor > 0),
    origem     VARCHAR(30) NOT NULL,
    criado_em  TIMESTAMPTZ NOT NULL
);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'databricks_spike') THEN
        CREATE ROLE databricks_spike LOGIN;
    END IF;
END
$$;

ALTER ROLE databricks_spike WITH LOGIN PASSWORD {senha};

REVOKE ALL ON SCHEMA public FROM databricks_spike;
GRANT CONNECT ON DATABASE serving TO databricks_spike;
GRANT USAGE ON SCHEMA spike TO databricks_spike;
GRANT INSERT, SELECT ON spike.teste_escrita TO databricks_spike;
