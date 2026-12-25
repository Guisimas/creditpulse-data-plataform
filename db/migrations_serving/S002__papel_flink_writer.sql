-- Papel de escrita do Flink no `serving` (fase 3).
-- Nasce sem LOGIN; `python -m db.papeis` ativa o login com a senha do Key Vault (pg-flink-senha).
-- Não recebe nenhum acesso ao `oltp`.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'flink_writer') THEN
        CREATE ROLE flink_writer NOLOGIN;
    END IF;
    -- Sem nome de banco fixo: `serving` na nuvem, outro nome nos testes.
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO flink_writer', current_database());
END;
$$;

GRANT USAGE ON SCHEMA serving TO flink_writer;

-- Tabelas de upsert dos jobs `posicao` e `carteira` (o sink JDBC apaga o segmento vazio).
GRANT SELECT, INSERT, UPDATE, DELETE ON
    serving.posicao_contrato,
    serving.posicao_carteira,
    serving.cliente_features
TO flink_writer;

-- Tabelas só de inserção: apenas pelas visões de entrada. As regras rodam com os direitos do
-- dono da visão, então o papel não precisa (nem tem) acesso direto a transicao_faixa e alerta.
GRANT INSERT ON serving.transicao_entrada, serving.alerta_entrada TO flink_writer;

-- Percentuais de provisão: só leitura.
GRANT SELECT ON serving.parametro_provisao TO flink_writer;
