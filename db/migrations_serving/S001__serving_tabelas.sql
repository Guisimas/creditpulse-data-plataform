-- Banco `serving` (fase 3). Cada tabela tem um único
-- escritor. O `atualizado_em` é sempre do banco: DEFAULT now() na inserção e o
-- gatilho serving.tocar_atualizado_em() na alteração.

CREATE SCHEMA serving;

CREATE OR REPLACE FUNCTION serving.tocar_atualizado_em()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.atualizado_em := now();
    RETURN NEW;
END;
$$;

-- 1.1 Percentuais de provisão por faixa (lidos pelo job `posicao` a cada fechamento de dia).
CREATE TABLE serving.parametro_provisao (
    faixa         VARCHAR(8)   NOT NULL,
    percentual    NUMERIC(5,4) NOT NULL,
    vigente_desde TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT pk_parametro_provisao PRIMARY KEY (faixa),
    CONSTRAINT ck_parametro_provisao_faixa CHECK (
        faixa IN ('em_dia', '1_30', '31_60', '61_90', 'mais_90')
    ),
    CONSTRAINT ck_parametro_provisao_percentual CHECK (percentual BETWEEN 0 AND 1)
);

INSERT INTO serving.parametro_provisao (faixa, percentual) VALUES
    ('em_dia',  0.0050),
    ('1_30',    0.0300),
    ('31_60',   0.1000),
    ('61_90',   0.3000),
    ('mais_90', 1.0000);

-- 1.2 Posição de cada contrato (escritor: job `posicao`, upsert).
CREATE TABLE serving.posicao_contrato (
    contrato_id       BIGINT        NOT NULL,
    cliente_id        BIGINT        NOT NULL,
    modalidade        VARCHAR(20)   NOT NULL,
    uf                CHAR(2)       NOT NULL,
    safra             CHAR(7)       NOT NULL,
    saldo_devedor     NUMERIC(12,2) NOT NULL,
    dias_atraso       INTEGER       NOT NULL,
    faixa_atraso      VARCHAR(8)    NOT NULL,
    provisao_estimada NUMERIC(12,2) NOT NULL,
    status            VARCHAR(20)   NOT NULL,
    data_referencia   DATE          NOT NULL,
    lsn               BIGINT        NOT NULL,
    atualizado_em     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT pk_posicao_contrato PRIMARY KEY (contrato_id),
    CONSTRAINT ck_posicao_contrato_modalidade CHECK (
        modalidade IN ('pessoal', 'consignado', 'cartao')
    ),
    CONSTRAINT ck_posicao_contrato_safra CHECK (safra ~ '^[0-9]{4}-[0-9]{2}$'),
    CONSTRAINT ck_posicao_contrato_saldo_nao_negativo CHECK (saldo_devedor >= 0),
    CONSTRAINT ck_posicao_contrato_dias_nao_negativo CHECK (dias_atraso >= 0),
    CONSTRAINT ck_posicao_contrato_faixa CHECK (
        faixa_atraso IN ('em_dia', '1_30', '31_60', '61_90', 'mais_90')
    ),
    CONSTRAINT ck_posicao_contrato_provisao_nao_negativa CHECK (provisao_estimada >= 0),
    CONSTRAINT ck_posicao_contrato_status CHECK (
        status IN ('ativo', 'liquidado', 'baixado_prejuizo')
    )
);

-- Consulta de referência da fase 4 (carteira ativa por segmento).
CREATE INDEX ix_posicao_contrato_segmento_ativo
    ON serving.posicao_contrato (modalidade, uf) WHERE status = 'ativo';

CREATE TRIGGER tg_posicao_contrato_atualizado_em
    BEFORE UPDATE ON serving.posicao_contrato
    FOR EACH ROW EXECUTE FUNCTION serving.tocar_atualizado_em();

-- 1.3 Carteira por modalidade e UF, só contratos ativos (escritor: job `carteira`, upsert).
CREATE TABLE serving.posicao_carteira (
    modalidade     VARCHAR(20)   NOT NULL,
    uf             CHAR(2)       NOT NULL,
    qtd_contratos  INTEGER       NOT NULL,
    saldo_total    NUMERIC(14,2) NOT NULL,
    saldo_em_dia   NUMERIC(14,2) NOT NULL,
    saldo_1_30     NUMERIC(14,2) NOT NULL,
    saldo_31_60    NUMERIC(14,2) NOT NULL,
    saldo_61_90    NUMERIC(14,2) NOT NULL,
    saldo_mais_90  NUMERIC(14,2) NOT NULL,
    over30_pct     NUMERIC(7,4)  NOT NULL,
    over90_pct     NUMERIC(7,4)  NOT NULL,
    provisao_total NUMERIC(14,2) NOT NULL,
    atualizado_em  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT pk_posicao_carteira PRIMARY KEY (modalidade, uf),
    CONSTRAINT ck_posicao_carteira_modalidade CHECK (
        modalidade IN ('pessoal', 'consignado', 'cartao')
    ),
    CONSTRAINT ck_posicao_carteira_qtd_nao_negativa CHECK (qtd_contratos >= 0),
    CONSTRAINT ck_posicao_carteira_saldo_nao_negativo CHECK (saldo_total >= 0),
    CONSTRAINT ck_posicao_carteira_faixas_somam_saldo CHECK (
        saldo_em_dia + saldo_1_30 + saldo_31_60 + saldo_61_90 + saldo_mais_90 = saldo_total
    ),
    CONSTRAINT ck_posicao_carteira_over30 CHECK (over30_pct BETWEEN 0 AND 1),
    CONSTRAINT ck_posicao_carteira_over90 CHECK (over90_pct BETWEEN 0 AND 1),
    CONSTRAINT ck_posicao_carteira_provisao_nao_negativa CHECK (provisao_total >= 0)
);

CREATE TRIGGER tg_posicao_carteira_atualizado_em
    BEFORE UPDATE ON serving.posicao_carteira
    FOR EACH ROW EXECUTE FUNCTION serving.tocar_atualizado_em();

-- 1.4 Transições de faixa (escritor: job `espelho`, insert idempotente pela visão de entrada).
CREATE TABLE serving.transicao_faixa (
    evento_id       UUID          NOT NULL,
    contrato_id     BIGINT        NOT NULL,
    cliente_id      BIGINT        NOT NULL,
    modalidade      VARCHAR(20)   NOT NULL,
    uf              CHAR(2)       NOT NULL,
    safra           CHAR(7)       NOT NULL,
    faixa_anterior  VARCHAR(8)    NOT NULL,
    faixa_nova      VARCHAR(8)    NOT NULL,
    dias_atraso     INTEGER       NOT NULL,
    saldo_devedor   NUMERIC(12,2) NOT NULL,
    data_referencia DATE          NOT NULL,
    processado_em   TIMESTAMPTZ   NOT NULL,
    gravado_em      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT pk_transicao_faixa PRIMARY KEY (evento_id),
    CONSTRAINT ck_transicao_faixa_modalidade CHECK (
        modalidade IN ('pessoal', 'consignado', 'cartao')
    ),
    CONSTRAINT ck_transicao_faixa_faixa_anterior CHECK (
        faixa_anterior IN ('em_dia', '1_30', '31_60', '61_90', 'mais_90')
    ),
    CONSTRAINT ck_transicao_faixa_faixa_nova CHECK (
        faixa_nova IN ('em_dia', '1_30', '31_60', '61_90', 'mais_90')
    ),
    CONSTRAINT ck_transicao_faixa_mudou CHECK (faixa_anterior <> faixa_nova),
    CONSTRAINT ck_transicao_faixa_dias_nao_negativo CHECK (dias_atraso >= 0),
    CONSTRAINT ck_transicao_faixa_saldo_nao_negativo CHECK (saldo_devedor >= 0)
);

CREATE INDEX ix_transicao_faixa_contrato_data ON serving.transicao_faixa (contrato_id, data_referencia);
CREATE INDEX ix_transicao_faixa_data ON serving.transicao_faixa (data_referencia);

-- 1.5 Alertas (escritor: job `espelho`, insert idempotente; o status de envio é da fase 4).
CREATE TABLE serving.alerta (
    alerta_id     UUID         NOT NULL,
    tipo          VARCHAR(20)  NOT NULL,
    severidade    VARCHAR(10)  NOT NULL,
    entidade_tipo VARCHAR(12)  NOT NULL,
    entidade_id   VARCHAR(60)  NOT NULL,
    descricao     VARCHAR(200) NOT NULL,
    metricas      JSONB        NOT NULL,
    versao_regra  VARCHAR(30)  NOT NULL,
    janela_inicio TIMESTAMPTZ,
    janela_fim    TIMESTAMPTZ,
    detectado_em  TIMESTAMPTZ  NOT NULL,
    status_envio  VARCHAR(10)  NOT NULL DEFAULT 'pendente',
    enviado_em    TIMESTAMPTZ,
    gravado_em    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT pk_alerta PRIMARY KEY (alerta_id),
    CONSTRAINT ck_alerta_tipo CHECK (tipo IN ('FAIXA_ATRASO', 'VELOCITY_CHECK', 'CONCENTRACAO')),
    CONSTRAINT ck_alerta_severidade CHECK (severidade IN ('INFO', 'ATENCAO', 'CRITICO')),
    CONSTRAINT ck_alerta_entidade_tipo CHECK (
        entidade_tipo IN ('contrato', 'cpf', 'dispositivo', 'segmento')
    ),
    -- O CPF nunca entra em claro: nenhuma sequência de 11 dígitos.
    CONSTRAINT ck_alerta_entidade_sem_cpf CHECK (entidade_id !~ '[0-9]{11}'),
    CONSTRAINT ck_alerta_status_envio CHECK (status_envio IN ('pendente', 'enviado', 'falhou')),
    CONSTRAINT ck_alerta_janela CHECK (janela_fim IS NULL OR janela_inicio <= janela_fim)
);

CREATE INDEX ix_alerta_pendente ON serving.alerta (detectado_em) WHERE status_envio = 'pendente';

-- 1.6 Features por cliente (escritor: job `carteira`, upsert).
CREATE TABLE serving.cliente_features (
    cliente_id            BIGINT        NOT NULL,
    dias_atraso_max       INTEGER       NOT NULL,
    qtd_propostas_24h     INTEGER       NOT NULL,
    comprometimento_renda NUMERIC(7,4)  NOT NULL,
    saldo_total           NUMERIC(14,2) NOT NULL,
    atualizado_em         TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT pk_cliente_features PRIMARY KEY (cliente_id),
    CONSTRAINT ck_cliente_features_dias_nao_negativo CHECK (dias_atraso_max >= 0),
    CONSTRAINT ck_cliente_features_propostas_nao_negativo CHECK (qtd_propostas_24h >= 0),
    CONSTRAINT ck_cliente_features_comprometimento_nao_negativo CHECK (comprometimento_renda >= 0),
    CONSTRAINT ck_cliente_features_saldo_nao_negativo CHECK (saldo_total >= 0)
);

CREATE TRIGGER tg_cliente_features_atualizado_em
    BEFORE UPDATE ON serving.cliente_features
    FOR EACH ROW EXECUTE FUNCTION serving.tocar_atualizado_em();

-- Visões de entrada: o sink JDBC grava em modo append e a regra transforma a
-- inserção em INSERT … ON CONFLICT DO NOTHING. Reler o mesmo evento não duplica nem sobrescreve o
-- status de envio. Os ids e as métricas chegam como texto e são convertidos aqui.
CREATE VIEW serving.transicao_entrada AS
SELECT
    evento_id::TEXT AS evento_id, contrato_id, cliente_id, modalidade, uf, safra,
    faixa_anterior, faixa_nova, dias_atraso, saldo_devedor, data_referencia, processado_em
FROM serving.transicao_faixa;

CREATE RULE rl_transicao_entrada_inserir AS ON INSERT TO serving.transicao_entrada
DO INSTEAD
INSERT INTO serving.transicao_faixa (
    evento_id, contrato_id, cliente_id, modalidade, uf, safra, faixa_anterior, faixa_nova,
    dias_atraso, saldo_devedor, data_referencia, processado_em
) VALUES (
    NEW.evento_id::UUID, NEW.contrato_id, NEW.cliente_id, NEW.modalidade, NEW.uf, NEW.safra,
    NEW.faixa_anterior, NEW.faixa_nova, NEW.dias_atraso, NEW.saldo_devedor, NEW.data_referencia,
    NEW.processado_em
)
ON CONFLICT (evento_id) DO NOTHING;

CREATE VIEW serving.alerta_entrada AS
SELECT
    alerta_id::TEXT AS alerta_id, tipo, severidade, entidade_tipo, entidade_id, descricao,
    metricas::TEXT AS metricas, versao_regra, janela_inicio, janela_fim, detectado_em
FROM serving.alerta;

CREATE RULE rl_alerta_entrada_inserir AS ON INSERT TO serving.alerta_entrada
DO INSTEAD
INSERT INTO serving.alerta (
    alerta_id, tipo, severidade, entidade_tipo, entidade_id, descricao, metricas, versao_regra,
    janela_inicio, janela_fim, detectado_em
) VALUES (
    NEW.alerta_id::UUID, NEW.tipo, NEW.severidade, NEW.entidade_tipo, NEW.entidade_id,
    NEW.descricao, NEW.metricas::JSONB, NEW.versao_regra, NEW.janela_inicio, NEW.janela_fim,
    NEW.detectado_em
)
ON CONFLICT (alerta_id) DO NOTHING;
