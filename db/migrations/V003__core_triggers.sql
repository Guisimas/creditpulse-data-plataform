-- Colunas de auditoria mantidas pelo banco com a hora real (FR-015).

CREATE OR REPLACE FUNCTION core.definir_atualizado_em()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.atualizado_em := clock_timestamp();
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION core.manter_criado_em()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.criado_em := OLD.criado_em;
    RETURN NEW;
END;
$$;

CREATE TRIGGER tg_cliente_atualizado_em
    BEFORE INSERT OR UPDATE ON core.cliente
    FOR EACH ROW EXECUTE FUNCTION core.definir_atualizado_em();

CREATE TRIGGER tg_cliente_criado_em_imutavel
    BEFORE UPDATE ON core.cliente
    FOR EACH ROW EXECUTE FUNCTION core.manter_criado_em();

CREATE TRIGGER tg_contrato_atualizado_em
    BEFORE INSERT OR UPDATE ON core.contrato
    FOR EACH ROW EXECUTE FUNCTION core.definir_atualizado_em();
