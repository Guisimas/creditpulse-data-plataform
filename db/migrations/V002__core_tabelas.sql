-- As sete tabelas do core de crédito (seção 4 do PRD), com todas as regras impostas no banco.
-- Toda constraint tem nome explícito: pk_, fk_, uq_, ck_ + tabela + regra.
-- Colunas de tempo: as de negócio recebem o instante simulado (gravado pelo simulador); as de
-- auditoria são mantidas pelo banco com a hora real (FR-015).

CREATE TABLE core.cliente (
    cliente_id      BIGINT GENERATED ALWAYS AS IDENTITY,
    cpf             CHAR(11)      NOT NULL,
    nome            VARCHAR(120)  NOT NULL,
    data_nascimento DATE          NOT NULL,
    uf              CHAR(2)       NOT NULL,
    municipio       VARCHAR(80)   NOT NULL,
    renda_mensal    NUMERIC(12,2) NOT NULL,
    score_bureau    SMALLINT      NOT NULL,
    criado_em       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    atualizado_em   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT pk_cliente PRIMARY KEY (cliente_id),
    CONSTRAINT uq_cliente_cpf UNIQUE (cpf),
    CONSTRAINT ck_cliente_cpf_valido CHECK (core.cpf_valido(cpf)),
    -- Idade de 18 a 90 anos na data de cadastro (que não muda), no fuso de São Paulo.
    CONSTRAINT ck_cliente_idade_18_90 CHECK (
        data_nascimento <= (criado_em AT TIME ZONE 'America/Sao_Paulo')::DATE - INTERVAL '18 years'
        AND data_nascimento > (criado_em AT TIME ZONE 'America/Sao_Paulo')::DATE - INTERVAL '91 years'
    ),
    CONSTRAINT ck_cliente_uf CHECK (uf IN (
        'AC', 'AL', 'AP', 'AM', 'BA', 'CE', 'DF', 'ES', 'GO', 'MA', 'MT', 'MS', 'MG', 'PA',
        'PB', 'PR', 'PE', 'PI', 'RJ', 'RN', 'RS', 'RO', 'RR', 'SC', 'SP', 'SE', 'TO'
    )),
    CONSTRAINT ck_cliente_renda_positiva CHECK (renda_mensal > 0),
    CONSTRAINT ck_cliente_score_0_1000 CHECK (score_bureau BETWEEN 0 AND 1000)
);

CREATE TABLE core.produto (
    produto_id      SMALLINT     NOT NULL,
    modalidade      VARCHAR(20)  NOT NULL,
    taxa_min_mensal NUMERIC(6,4) NOT NULL,
    taxa_max_mensal NUMERIC(6,4) NOT NULL,
    prazo_max_meses SMALLINT     NOT NULL,
    CONSTRAINT pk_produto PRIMARY KEY (produto_id),
    CONSTRAINT uq_produto_modalidade UNIQUE (modalidade),
    CONSTRAINT ck_produto_modalidade CHECK (modalidade IN ('pessoal', 'consignado', 'cartao')),
    CONSTRAINT ck_produto_taxa_min_positiva CHECK (taxa_min_mensal > 0),
    CONSTRAINT ck_produto_taxa_min_le_max CHECK (taxa_min_mensal <= taxa_max_mensal),
    CONSTRAINT ck_produto_prazo_positivo CHECK (prazo_max_meses > 0)
);

CREATE TABLE core.proposta (
    proposta_id      BIGINT GENERATED ALWAYS AS IDENTITY,
    cliente_id       BIGINT        NOT NULL,
    produto_id       SMALLINT      NOT NULL,
    dispositivo_id   UUID          NOT NULL,
    canal            VARCHAR(15)   NOT NULL,
    valor_solicitado NUMERIC(12,2) NOT NULL,
    prazo_meses      SMALLINT      NOT NULL,
    status           VARCHAR(15)   NOT NULL,
    motivo_recusa    VARCHAR(60),
    criado_em        TIMESTAMPTZ   NOT NULL,
    decidido_em      TIMESTAMPTZ,
    CONSTRAINT pk_proposta PRIMARY KEY (proposta_id),
    CONSTRAINT fk_proposta_cliente FOREIGN KEY (cliente_id) REFERENCES core.cliente (cliente_id),
    CONSTRAINT fk_proposta_produto FOREIGN KEY (produto_id) REFERENCES core.produto (produto_id),
    CONSTRAINT ck_proposta_canal CHECK (canal IN ('app', 'agencia', 'correspondente')),
    CONSTRAINT ck_proposta_valor_positivo CHECK (valor_solicitado > 0),
    CONSTRAINT ck_proposta_prazo_positivo CHECK (prazo_meses > 0),
    CONSTRAINT ck_proposta_status CHECK (
        status IN ('em_analise', 'aprovada', 'recusada', 'cancelada')
    ),
    CONSTRAINT ck_proposta_motivo_se_recusada CHECK (
        status <> 'recusada' OR motivo_recusa IS NOT NULL
    ),
    CONSTRAINT ck_proposta_decidido_ge_criado CHECK (decidido_em >= criado_em)
);

CREATE TABLE core.contrato (
    contrato_id       BIGINT GENERATED ALWAYS AS IDENTITY,
    proposta_id       BIGINT        NOT NULL,
    cliente_id        BIGINT        NOT NULL,
    produto_id        SMALLINT      NOT NULL,
    valor_principal   NUMERIC(12,2) NOT NULL,
    -- A faixa do produto é validada na aplicação (regra entre linhas, PRD seção 4).
    taxa_juros_mensal NUMERIC(6,4)  NOT NULL,
    prazo_meses       SMALLINT      NOT NULL,
    data_contratacao  DATE          NOT NULL,
    saldo_devedor     NUMERIC(12,2) NOT NULL,
    status            VARCHAR(20)   NOT NULL,
    atualizado_em     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT pk_contrato PRIMARY KEY (contrato_id),
    CONSTRAINT fk_contrato_proposta FOREIGN KEY (proposta_id) REFERENCES core.proposta (proposta_id),
    CONSTRAINT uq_contrato_proposta UNIQUE (proposta_id),
    CONSTRAINT fk_contrato_cliente FOREIGN KEY (cliente_id) REFERENCES core.cliente (cliente_id),
    CONSTRAINT fk_contrato_produto FOREIGN KEY (produto_id) REFERENCES core.produto (produto_id),
    CONSTRAINT ck_contrato_principal_positivo CHECK (valor_principal > 0),
    CONSTRAINT ck_contrato_prazo_positivo CHECK (prazo_meses > 0),
    CONSTRAINT ck_contrato_saldo_nao_negativo CHECK (saldo_devedor >= 0),
    CONSTRAINT ck_contrato_status CHECK (status IN ('ativo', 'liquidado', 'baixado_prejuizo'))
);

CREATE TABLE core.parcela (
    parcela_id      BIGINT GENERATED ALWAYS AS IDENTITY,
    contrato_id     BIGINT        NOT NULL,
    numero          SMALLINT      NOT NULL,
    data_vencimento DATE          NOT NULL,
    valor_parcela   NUMERIC(12,2) NOT NULL,
    valor_pago      NUMERIC(12,2) NOT NULL DEFAULT 0,
    status          VARCHAR(15)   NOT NULL,
    data_pagamento  DATE,
    CONSTRAINT pk_parcela PRIMARY KEY (parcela_id),
    CONSTRAINT fk_parcela_contrato FOREIGN KEY (contrato_id) REFERENCES core.contrato (contrato_id),
    CONSTRAINT uq_parcela_contrato_numero UNIQUE (contrato_id, numero),
    CONSTRAINT ck_parcela_numero_positivo CHECK (numero > 0),
    CONSTRAINT ck_parcela_valor_positivo CHECK (valor_parcela > 0),
    CONSTRAINT ck_parcela_valor_pago_nao_negativo CHECK (valor_pago >= 0),
    CONSTRAINT ck_parcela_valor_pago_le_valor CHECK (valor_pago <= valor_parcela),
    CONSTRAINT ck_parcela_status CHECK (status IN ('aberta', 'vencida', 'paga', 'paga_atraso')),
    CONSTRAINT ck_parcela_data_pagamento_se_paga CHECK (
        status NOT LIKE 'paga%' OR data_pagamento IS NOT NULL
    )
);

CREATE TABLE core.pagamento (
    pagamento_id    BIGINT GENERATED ALWAYS AS IDENTITY,
    parcela_id      BIGINT        NOT NULL,
    valor           NUMERIC(12,2) NOT NULL,
    meio            VARCHAR(15)   NOT NULL,
    idempotency_key UUID          NOT NULL,
    pago_em         TIMESTAMPTZ   NOT NULL,
    CONSTRAINT pk_pagamento PRIMARY KEY (pagamento_id),
    CONSTRAINT fk_pagamento_parcela FOREIGN KEY (parcela_id) REFERENCES core.parcela (parcela_id),
    CONSTRAINT ck_pagamento_valor_positivo CHECK (valor > 0),
    CONSTRAINT ck_pagamento_meio CHECK (meio IN ('boleto', 'pix', 'debito_conta', 'debito_folha')),
    CONSTRAINT uq_pagamento_idempotency_key UNIQUE (idempotency_key)
);

-- Relógio do sistema: uma linha por dia simulado fechado.
CREATE TABLE core.calendario_operacional (
    data_referencia DATE        NOT NULL,
    fechado_em      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pk_calendario_operacional PRIMARY KEY (data_referencia)
);
