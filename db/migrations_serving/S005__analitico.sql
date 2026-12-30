-- Fase 6 (caminho analítico): safra mensal, roll rate, registro da carga diária e permissões do
-- `databricks_writer`. O `serving` não é capturado pelo Debezium: as tabelas novas não entram em
-- nenhuma publicação nem pedem `.avsc`. Escritor único das quatro tabelas do caminho analítico
-- (`pd_contrato` e as três abaixo): `databricks_writer`.

-- 1. Curva de safra: participação do valor contratado que passou de 30, 60 e 90 dias de atraso até
-- o fim de cada MOB (curva acumulada). Uma linha por safra, modalidade e MOB.
CREATE TABLE serving.safra_mensal (
    safra         CHAR(7)       NOT NULL,
    modalidade    VARCHAR(20)   NOT NULL,
    mob           SMALLINT      NOT NULL,
    qtd_contratos INTEGER       NOT NULL,
    saldo_inicial NUMERIC(14,2) NOT NULL,
    over30_pct    NUMERIC(7,4)  NOT NULL,
    over60_pct    NUMERIC(7,4)  NOT NULL,
    over90_pct    NUMERIC(7,4)  NOT NULL,
    calculado_em  TIMESTAMPTZ   NOT NULL,
    CONSTRAINT pk_safra_mensal PRIMARY KEY (safra, modalidade, mob),
    CONSTRAINT ck_safra_mensal_safra CHECK (safra ~ '^[0-9]{4}-[0-9]{2}$'),
    CONSTRAINT ck_safra_mensal_modalidade CHECK (modalidade IN ('consignado', 'pessoal', 'cartao')),
    CONSTRAINT ck_safra_mensal_mob CHECK (mob >= 0),
    -- O mínimo de contratos por safra e modalidade é da carga (`min_contratos_safra`, ajustável
    -- sem migração); aqui, só que a linha tem contrato.
    CONSTRAINT ck_safra_mensal_qtd_positiva CHECK (qtd_contratos > 0),
    CONSTRAINT ck_safra_mensal_saldo_positivo CHECK (saldo_inicial > 0),
    CONSTRAINT ck_safra_mensal_pct CHECK (
        over30_pct BETWEEN 0 AND 100 AND over60_pct BETWEEN 0 AND 100
        AND over90_pct BETWEEN 0 AND 100
    ),
    CONSTRAINT ck_safra_mensal_pct_ordem CHECK (over30_pct >= over60_pct AND over60_pct >= over90_pct)
);

-- 2. Roll rate: migração da faixa no fim do mês anterior para a faixa no fim do mês, com os
-- destinos de saída da carteira. A soma de `pct` por mês, modalidade e origem é 100 (conferida por
-- consulta: um CHECK vale por linha).
CREATE TABLE serving.roll_rate_mensal (
    mes_referencia CHAR(7)       NOT NULL,
    modalidade     VARCHAR(20)   NOT NULL,
    faixa_origem   VARCHAR(8)    NOT NULL,
    faixa_destino  VARCHAR(16)   NOT NULL,
    qtd_contratos  INTEGER       NOT NULL,
    saldo          NUMERIC(14,2) NOT NULL,
    pct            NUMERIC(7,4)  NOT NULL,
    calculado_em   TIMESTAMPTZ   NOT NULL,
    CONSTRAINT pk_roll_rate_mensal PRIMARY KEY (
        mes_referencia, modalidade, faixa_origem, faixa_destino
    ),
    CONSTRAINT ck_roll_rate_mensal_mes CHECK (mes_referencia ~ '^[0-9]{4}-[0-9]{2}$'),
    CONSTRAINT ck_roll_rate_mensal_modalidade CHECK (
        modalidade IN ('consignado', 'pessoal', 'cartao')
    ),
    CONSTRAINT ck_roll_rate_mensal_origem CHECK (
        faixa_origem IN ('em_dia', '1_30', '31_60', '61_90', 'mais_90')
    ),
    CONSTRAINT ck_roll_rate_mensal_destino CHECK (
        faixa_destino IN ('em_dia', '1_30', '31_60', '61_90', 'mais_90', 'liquidado',
                          'baixado_prejuizo')
    ),
    CONSTRAINT ck_roll_rate_mensal_qtd_positiva CHECK (qtd_contratos > 0),
    CONSTRAINT ck_roll_rate_mensal_saldo_nao_negativo CHECK (saldo >= 0),
    CONSTRAINT ck_roll_rate_mensal_pct CHECK (pct BETWEEN 0 AND 100)
);

-- 3. Registro de cada execução da carga diária (`execucao_id` = `run_id` do Databricks).
-- `em_andamento` numa transação própria no início; `concluida` na transação dos dados; `falhou`
-- nas falhas tratadas pelo job ou, para uma execução que morreu, pela execução seguinte.
CREATE TABLE serving.carga_diaria (
    execucao_id         VARCHAR(40) NOT NULL,
    dia_real            DATE        NOT NULL,
    status              VARCHAR(12) NOT NULL,
    iniciada_em         TIMESTAMPTZ NOT NULL,
    concluida_em        TIMESTAMPTZ,
    dia_simulado_inicio DATE,
    dia_simulado_fim    DATE,
    data_referencia     DATE,
    versao_modelo       VARCHAR(60),
    contagens           JSONB,
    motivo              TEXT,
    CONSTRAINT pk_carga_diaria PRIMARY KEY (execucao_id),
    CONSTRAINT ck_carga_diaria_status CHECK (status IN ('em_andamento', 'concluida', 'falhou')),
    CONSTRAINT ck_carga_diaria_concluida_em CHECK (
        (status = 'concluida') = (concluida_em IS NOT NULL)
    ),
    CONSTRAINT ck_carga_diaria_concluida_ge_iniciada CHECK (concluida_em >= iniciada_em),
    CONSTRAINT ck_carga_diaria_concluida_com_data CHECK (
        status <> 'concluida' OR data_referencia IS NOT NULL
    ),
    CONSTRAINT ck_carga_diaria_dias CHECK (dia_simulado_fim >= dia_simulado_inicio),
    CONSTRAINT ck_carga_diaria_dias_juntos CHECK (
        (dia_simulado_inicio IS NULL) = (dia_simulado_fim IS NULL)
    ),
    CONSTRAINT ck_carga_diaria_motivo CHECK ((status = 'falhou') = (motivo IS NOT NULL))
);

CREATE INDEX ix_carga_diaria_concluida ON serving.carga_diaria (concluida_em DESC)
    WHERE status = 'concluida';

-- 4. Notas por data: a página Risco e a troca do dia inteiro filtram por `data_referencia`.
CREATE INDEX ix_pd_contrato_data ON serving.pd_contrato (data_referencia);

-- 5. Permissões. O `databricks_writer` não ganha `CREATE` no schema: as tabelas de passagem da
-- carga são temporárias (`TEMPORARY` no banco). `DELETE` só nas tabelas que a carga substitui
-- por grupo (a linha que deixou de existir sai); o registro das execuções não se apaga. Nada no
-- `oltp`.
GRANT DELETE ON serving.pd_contrato, serving.safra_mensal, serving.roll_rate_mensal
TO databricks_writer;
GRANT SELECT, INSERT, UPDATE ON
    serving.safra_mensal,
    serving.roll_rate_mensal,
    serving.carga_diaria
TO databricks_writer;
DO $$
BEGIN
    EXECUTE format('GRANT TEMPORARY ON DATABASE %I TO databricks_writer', current_database());
END;
$$;

GRANT SELECT ON serving.safra_mensal, serving.roll_rate_mensal TO powerbi_reader;
-- A API não lê o registro; o `monitor-saude` (mesmo papel) e o `make carga-status`, sim.
GRANT SELECT ON serving.carga_diaria TO api_reader;
