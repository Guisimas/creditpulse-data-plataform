"""Padrões injetados no histórico reduzido (FR-021 a FR-024, FR-029a; SC-007)."""

from __future__ import annotations

import psycopg
import pytest

ULTIMO_DIA = "date '2025-12-31'"


def _consulta(dsn: str, sql: str, *params):
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


def test_over90_por_modalidade_cartao_pessoal_consignado(carga_reduzida):
    linhas = _consulta(
        carga_reduzida,
        f"""
        SELECT pr.modalidade,
               avg((EXISTS (SELECT 1 FROM core.parcela AS p
                            WHERE p.contrato_id = c.contrato_id AND p.status = 'vencida'
                              AND p.data_vencimento < {ULTIMO_DIA} - 90))::int) AS over90
        FROM core.contrato AS c JOIN core.produto AS pr ON pr.produto_id = c.produto_id
        GROUP BY pr.modalidade
        """,
    )
    taxa = dict(linhas)
    assert taxa["cartao"] > taxa["pessoal"] > taxa["consignado"] > 0


def test_safra_piorada_tem_o_maior_over30_no_mob6(carga_reduzida):
    linhas = _consulta(
        carga_reduzida,
        """
        SELECT to_char(c.data_contratacao, 'YYYY-MM') AS safra,
               avg((EXISTS (
                   SELECT 1 FROM core.parcela AS p
                   WHERE p.contrato_id = c.contrato_id
                     AND p.data_vencimento + 30 < (c.data_contratacao + interval '6 months')::date
                     AND (p.data_pagamento IS NULL OR p.data_pagamento > p.data_vencimento + 30)
               ))::int) AS over30_mob6
        FROM core.contrato AS c
        WHERE c.data_contratacao < date '2025-07-01'
        GROUP BY 1 ORDER BY 2 DESC
        """,
    )
    assert linhas[0][0] == "2025-04"


@pytest.mark.parametrize("coluna", ["cliente_id", "dispositivo_id"])
def test_rajadas_de_5_ou_mais_em_10_minutos(carga_reduzida, coluna):
    maior = _consulta(
        carga_reduzida,
        f"""
        SELECT max(n) FROM (
            SELECT count(*) OVER (
                PARTITION BY {coluna} ORDER BY criado_em
                RANGE BETWEEN interval '10 minutes' PRECEDING AND CURRENT ROW) AS n
            FROM core.proposta) AS janelas
        """,
    )[0][0]
    assert maior >= 5


def test_concentracao_de_pessoal_na_bahia(carga_reduzida):
    na_janela, fora = _consulta(
        carga_reduzida,
        """
        SELECT
          count(*) FILTER (WHERE p.criado_em::date BETWEEN '2025-09-01' AND '2025-09-21') / 21.0,
          count(*) FILTER (WHERE p.criado_em::date NOT BETWEEN '2025-09-01' AND '2025-09-21')
            / 344.0
        FROM core.proposta AS p
        JOIN core.cliente AS c ON c.cliente_id = p.cliente_id
        JOIN core.produto AS pr ON pr.produto_id = p.produto_id
        WHERE c.uf = 'BA' AND pr.modalidade = 'pessoal'
        """,
    )[0]
    assert na_janela > 2 * fora


def test_fechamento_marca_vencidas_e_nao_deixa_aberta_atrasada(carga_reduzida):
    abertas_atrasadas, vencidas = _consulta(
        carga_reduzida,
        f"""
        SELECT count(*) FILTER (WHERE status = 'aberta' AND data_vencimento <= {ULTIMO_DIA}),
               count(*) FILTER (WHERE status = 'vencida')
        FROM core.parcela
        """,
    )[0]
    assert abertas_atrasadas == 0
    assert vencidas > 0


def test_ciclo_de_vida_dos_contratos(carga_reduzida):
    (sem_regra,) = _consulta(
        carga_reduzida,
        f"""
        SELECT count(*) FROM core.contrato AS c
        WHERE (c.status = 'baixado_prejuizo') <> EXISTS (
                SELECT 1 FROM core.parcela AS p WHERE p.contrato_id = c.contrato_id
                AND p.status = 'vencida' AND p.data_vencimento < {ULTIMO_DIA} - 180)
           OR (c.status = 'liquidado') <> (
                NOT EXISTS (SELECT 1 FROM core.parcela AS p WHERE p.contrato_id = c.contrato_id
                            AND p.status IN ('aberta', 'vencida'))
                AND c.status <> 'baixado_prejuizo')
           OR (c.status = 'liquidado' AND c.saldo_devedor <> 0)
        """,
    )[0]
    assert sem_regra == 0
    status = dict(
        _consulta(carga_reduzida, "SELECT status, count(*) FROM core.contrato GROUP BY 1")
    )
    assert status.get("liquidado", 0) > 0
    assert status.get("baixado_prejuizo", 0) > 0


def test_pagamentos_integrais_unicos_e_meio_do_consignado(carga_reduzida):
    (problemas,) = _consulta(
        carga_reduzida,
        """
        SELECT
          (SELECT count(*) FROM core.pagamento AS g JOIN core.parcela AS p USING (parcela_id)
           WHERE g.valor <> p.valor_parcela OR p.valor_pago <> p.valor_parcela
              OR p.data_pagamento <> (g.pago_em AT TIME ZONE 'America/Sao_Paulo')::date)
        + (SELECT count(*) FROM (SELECT parcela_id FROM core.pagamento GROUP BY 1
                                 HAVING count(*) > 1) AS d)
        + (SELECT count(*) FROM core.parcela AS p WHERE p.status LIKE 'paga%%'
           AND NOT EXISTS (SELECT 1 FROM core.pagamento AS g WHERE g.parcela_id = p.parcela_id))
        + (SELECT count(*) FROM core.pagamento AS g JOIN core.parcela AS p USING (parcela_id)
           JOIN core.contrato AS c USING (contrato_id) JOIN core.produto AS pr USING (produto_id)
           WHERE pr.modalidade = 'consignado' AND g.meio <> 'debito_folha')
        """,
    )[0]
    assert problemas == 0


def test_taxa_dos_contratos_na_faixa_do_produto(carga_reduzida):
    (fora,) = _consulta(
        carga_reduzida,
        "SELECT count(*) FROM core.contrato AS c JOIN core.produto AS p USING (produto_id) "
        "WHERE c.taxa_juros_mensal NOT BETWEEN p.taxa_min_mensal AND p.taxa_max_mensal "
        "   OR c.prazo_meses > p.prazo_max_meses",
    )[0]
    assert fora == 0


def test_calendario_tem_os_365_dias(carga_reduzida):
    dias, primeiro, ultimo = _consulta(
        carga_reduzida,
        "SELECT count(*), min(data_referencia), max(data_referencia) "
        "FROM core.calendario_operacional",
    )[0]
    assert dias == 365
    assert (str(primeiro), str(ultimo)) == ("2025-01-01", "2025-12-31")
