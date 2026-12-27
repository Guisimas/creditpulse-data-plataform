-- Fase 4 (consumo): colunas de envio dos alertas, resumos de fechamento, PD por contrato, visão
-- de leitura dos alertas, índices da API e papéis de leitura e de envio.
-- O `serving` não é capturado pelo Debezium: esta migração não pede `.avsc` novo.
-- Nenhuma tabela da fase 3 muda de escritor. Em `alerta`, o job `espelho` continua o único
-- escritor das colunas de conteúdo; a função de envio escreve só as colunas de envio, por coluna.

-- 1. Colunas de envio em `serving.alerta`.
ALTER TABLE serving.alerta
    ADD COLUMN mensagem_id  VARCHAR(25),
    ADD COLUMN resumo_id    UUID,
    ADD COLUMN reservado_em TIMESTAMPTZ,
    ADD COLUMN tentativas   SMALLINT     NOT NULL DEFAULT 0,
    ADD COLUMN motivo       VARCHAR(200);

-- `enviando` é a reserva feita antes do pedido ao canal (no máximo uma mensagem por alerta).
ALTER TABLE serving.alerta DROP CONSTRAINT ck_alerta_status_envio;
ALTER TABLE serving.alerta
    ADD CONSTRAINT ck_alerta_status_envio CHECK (
        status_envio IN ('pendente', 'enviando', 'enviado', 'falhou')
    ),
    ADD CONSTRAINT ck_alerta_enviado_completo CHECK (
        status_envio <> 'enviado' OR (enviado_em IS NOT NULL AND mensagem_id IS NOT NULL)
    ),
    ADD CONSTRAINT ck_alerta_resumo_so_faixa CHECK (resumo_id IS NULL OR tipo = 'FAIXA_ATRASO'),
    ADD CONSTRAINT ck_alerta_tentativas_nao_negativo CHECK (tentativas >= 0),
    -- A URL do webhook nunca vai para o banco, nem dentro de uma mensagem de erro.
    ADD CONSTRAINT ck_alerta_motivo_sem_url CHECK (
        motivo IS NULL OR motivo !~* 'discord(app)?\.com/api/webhooks'
    );

-- 2. Resumo de fechamento: um por dia simulado e complemento. Escritor único: a função de envio.
CREATE TABLE serving.resumo_envio (
    resumo_id       UUID          NOT NULL,
    data_referencia DATE          NOT NULL,
    complemento     SMALLINT      NOT NULL,
    qtd_contratos   INTEGER       NOT NULL,
    saldo_total     NUMERIC(14,2) NOT NULL,
    status_envio    VARCHAR(10)   NOT NULL DEFAULT 'pendente',
    reservado_em    TIMESTAMPTZ,
    enviado_em      TIMESTAMPTZ,
    mensagem_id     VARCHAR(25),
    tentativas      SMALLINT      NOT NULL DEFAULT 0,
    motivo          VARCHAR(200),
    criado_em       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT pk_resumo_envio PRIMARY KEY (resumo_id),
    CONSTRAINT uq_resumo_envio_dia_complemento UNIQUE (data_referencia, complemento),
    CONSTRAINT ck_resumo_envio_complemento_nao_negativo CHECK (complemento >= 0),
    CONSTRAINT ck_resumo_envio_qtd_positiva CHECK (qtd_contratos > 0),
    CONSTRAINT ck_resumo_envio_saldo_nao_negativo CHECK (saldo_total >= 0),
    CONSTRAINT ck_resumo_envio_status CHECK (
        status_envio IN ('pendente', 'enviando', 'enviado', 'falhou')
    ),
    CONSTRAINT ck_resumo_envio_enviado_completo CHECK (
        status_envio <> 'enviado' OR (enviado_em IS NOT NULL AND mensagem_id IS NOT NULL)
    ),
    CONSTRAINT ck_resumo_envio_tentativas_nao_negativo CHECK (tentativas >= 0),
    CONSTRAINT ck_resumo_envio_motivo_sem_url CHECK (
        motivo IS NULL OR motivo !~* 'discord(app)?\.com/api/webhooks'
    )
);

ALTER TABLE serving.alerta
    ADD CONSTRAINT fk_alerta_resumo FOREIGN KEY (resumo_id)
        REFERENCES serving.resumo_envio (resumo_id);

-- 3. PD por contrato: vazia nesta fase. Escritor único: `databricks_writer` (caminho analítico).
-- Sem FK para `posicao_contrato`: os escritores são independentes e a nota pode chegar antes da
-- posição numa sessão nova.
CREATE TABLE serving.pd_contrato (
    contrato_id     BIGINT       NOT NULL,
    data_referencia DATE         NOT NULL,
    pd              NUMERIC(7,6) NOT NULL,
    faixa_risco     VARCHAR(5)   NOT NULL,
    versao_modelo   VARCHAR(60)  NOT NULL,
    escorado_em     TIMESTAMPTZ  NOT NULL,
    CONSTRAINT pk_pd_contrato PRIMARY KEY (contrato_id, data_referencia),
    CONSTRAINT ck_pd_contrato_pd CHECK (pd BETWEEN 0 AND 1),
    CONSTRAINT ck_pd_contrato_faixa_risco CHECK (faixa_risco IN ('baixo', 'medio', 'alto')),
    CONSTRAINT ck_pd_contrato_versao_preenchida CHECK (length(btrim(versao_modelo)) > 0)
);

-- 3a. Visão de leitura dos alertas para a API e o relatório. O CPF já vem mascarado do
-- processamento; o identificador de dispositivo sai abreviado (8 caracteres e reticências).
-- Ficam fora: o identificador completo e as colunas internas do envio.
CREATE VIEW serving.alerta_consumo AS
SELECT
    alerta_id, tipo, severidade, entidade_tipo,
    CASE
        WHEN entidade_tipo = 'dispositivo' THEN left(entidade_id, 8) || '…'
        ELSE entidade_id
    END AS entidade_exibida,
    descricao, metricas, versao_regra, janela_inicio, janela_fim, detectado_em, status_envio,
    enviado_em, resumo_id, gravado_em
FROM serving.alerta;

-- 4. Índices das consultas da API e da varredura dos envios presos.
CREATE INDEX ix_posicao_contrato_cliente ON serving.posicao_contrato (cliente_id);
CREATE INDEX ix_alerta_detectado ON serving.alerta (detectado_em DESC, alerta_id);
CREATE INDEX ix_alerta_tipo_detectado ON serving.alerta (tipo, detectado_em DESC, alerta_id);
CREATE INDEX ix_alerta_enviando ON serving.alerta (reservado_em) WHERE status_envio = 'enviando';
CREATE INDEX ix_alerta_resumo ON serving.alerta (resumo_id) WHERE resumo_id IS NOT NULL;

-- 5. Papéis. Nascem sem LOGIN; `python -m db.papeis` ativa o login com a senha do Key Vault.
-- `databricks_writer` fica sem login até a fase 6. Nenhum recebe acesso ao `oltp`.
DO $$
DECLARE
    papel TEXT;
BEGIN
    FOREACH papel IN ARRAY ARRAY['api_reader', 'powerbi_reader', 'alerta_envio',
                                 'databricks_writer']
    LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = papel) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', papel);
        END IF;
        -- Sem nome de banco fixo: `serving` na nuvem, outro nome nos testes.
        EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), papel);
    END LOOP;
END;
$$;

GRANT USAGE ON SCHEMA serving TO api_reader, powerbi_reader, alerta_envio, databricks_writer;

-- API: só leitura, e os alertas só pela visão.
GRANT SELECT ON
    serving.posicao_contrato,
    serving.posicao_carteira,
    serving.cliente_features,
    serving.transicao_faixa,
    serving.alerta_consumo,
    serving.pd_contrato
TO api_reader;

-- Power BI: só leitura, e os alertas só pela visão.
GRANT SELECT ON
    serving.posicao_carteira,
    serving.posicao_contrato,
    serving.transicao_faixa,
    serving.alerta_consumo,
    serving.parametro_provisao,
    serving.pd_contrato
TO powerbi_reader;

-- Função de envio: lê alertas, resumos e posição (segmentos do resumo); escreve só as colunas
-- de envio do alerta e a tabela de resumos.
GRANT SELECT ON serving.alerta, serving.resumo_envio, serving.posicao_contrato TO alerta_envio;
GRANT UPDATE (status_envio, enviado_em, mensagem_id, resumo_id, reservado_em, tentativas, motivo)
    ON serving.alerta TO alerta_envio;
GRANT INSERT, UPDATE ON serving.resumo_envio TO alerta_envio;

-- Caminho analítico (fase 6): única escrita em `pd_contrato`.
GRANT SELECT, INSERT, UPDATE ON serving.pd_contrato TO databricks_writer;
