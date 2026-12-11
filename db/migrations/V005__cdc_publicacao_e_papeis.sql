-- Preparação para a captura de mudanças da fase 2 (FR-017) e papéis de menor privilégio.
-- Os papéis nascem sem LOGIN; `python -m db.papeis` ativa o login com as senhas do Key Vault.

-- O evento de update precisa trazer o estado anterior completo (mudança de status).
ALTER TABLE core.contrato REPLICA IDENTITY FULL;
ALTER TABLE core.parcela REPLICA IDENTITY FULL;

CREATE INDEX ix_parcela_status_vencimento ON core.parcela (status, data_vencimento);
CREATE INDEX ix_proposta_cliente_criado_em ON core.proposta (cliente_id, criado_em);

CREATE PUBLICATION creditpulse_pub FOR TABLE
    core.cliente,
    core.produto,
    core.proposta,
    core.contrato,
    core.parcela,
    core.pagamento,
    core.calendario_operacional;

-- Papéis são do servidor inteiro: só são criados se ainda não existirem.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'debezium') THEN
        CREATE ROLE debezium NOLOGIN REPLICATION;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'simulador') THEN
        CREATE ROLE simulador NOLOGIN;
    END IF;
    -- Sem nome de banco fixo: `oltp` na nuvem, outro nome nos testes.
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO debezium, simulador', current_database());
END;
$$;

-- Captura: só replicação e leitura do core.
GRANT USAGE ON SCHEMA core TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA core TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA core GRANT SELECT ON TABLES TO debezium;

-- Simulador: lê e grava no core, sem DELETE, TRUNCATE nem DDL.
GRANT USAGE ON SCHEMA core TO simulador;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA core TO simulador;
ALTER DEFAULT PRIVILEGES IN SCHEMA core GRANT SELECT, INSERT, UPDATE ON TABLES TO simulador;
-- A carga histórica grava chaves explícitas (determinísticas) e depois avança as sequências.
GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA core TO simulador;
ALTER DEFAULT PRIVILEGES IN SCHEMA core GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO simulador;
