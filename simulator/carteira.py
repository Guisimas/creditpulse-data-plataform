"""Leitura do estado da carteira e aplicação de pagamentos, comuns ao histórico e ao ao vivo.

As consultas só enxergam o que não muda durante o próprio dia (clientes com proposta antes do
dia; parcelas em aberto ou pagas no próprio dia), então o plano de um dia é o mesmo antes e
depois de uma queda no meio dele (FR-026).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from datetime import date, timedelta

import psycopg

from simulator.banco import atualizar_de, copiar
from simulator.dominio.atraso import ParcelaEmAberto, PlanoPagamento
from simulator.dominio.propostas import ClienteExistente, inicio_do_dia


def clientes_elegiveis(conn: psycopg.Connection, dia: date) -> list[ClienteExistente]:
    linhas = conn.execute(
        "SELECT c.cliente_id, c.uf, c.score_bureau FROM core.cliente AS c "
        "WHERE EXISTS (SELECT 1 FROM core.proposta AS p "
        "              WHERE p.cliente_id = c.cliente_id AND p.criado_em < %s) "
        "ORDER BY c.cliente_id",
        (inicio_do_dia(dia),),
    ).fetchall()
    return [ClienteExistente(*linha) for linha in linhas]


def parcelas_em_aberto(
    conn: psycopg.Connection, dia: date, atraso_maximo_dias: int
) -> list[ParcelaEmAberto]:
    """Candidatas a pagamento no dia: vencidas há no máximo `atraso_maximo_dias` dias."""
    linhas = conn.execute(
        "SELECT pa.parcela_id, pa.contrato_id, pa.numero, pa.data_vencimento, pa.valor_parcela, "
        "       pa.status, pr.modalidade, cl.uf, cl.score_bureau, co.data_contratacao, "
        "       co.prazo_meses, co.valor_principal, co.taxa_juros_mensal "
        "FROM core.parcela AS pa "
        "JOIN core.contrato AS co ON co.contrato_id = pa.contrato_id "
        "JOIN core.cliente AS cl ON cl.cliente_id = co.cliente_id "
        "JOIN core.produto AS pr ON pr.produto_id = co.produto_id "
        "WHERE pa.data_vencimento BETWEEN %s AND %s "
        "  AND (pa.status IN ('aberta', 'vencida') OR pa.data_pagamento = %s) "
        "  AND co.status <> 'baixado_prejuizo' "
        "ORDER BY pa.parcela_id",
        (dia - timedelta(days=atraso_maximo_dias), dia, dia),
    ).fetchall()
    return [ParcelaEmAberto(*linha) for linha in linhas]


def aplicar_pagamentos(
    conn: psycopg.Connection, pagamentos: Sequence[PlanoPagamento], primeiro_id: int | None = None
) -> dict[str, int]:
    """Insere os pagamentos e atualiza parcelas e contratos; devolve as linhas por tabela.

    Com `primeiro_id`, as chaves de `pagamento` são explícitas (carga histórica determinística).
    """
    if not pagamentos:
        return {"pagamento": 0, "parcela": 0, "contrato": 0}
    colunas = ["parcela_id", "valor", "meio", "idempotency_key", "pago_em"]
    linhas = [[p.parcela_id, p.valor, p.meio, p.idempotency_key, p.pago_em] for p in pagamentos]
    if primeiro_id is not None:
        colunas.insert(0, "pagamento_id")
        linhas = [[primeiro_id + i, *linha] for i, linha in enumerate(linhas)]
    inseridos = copiar(conn, "core.pagamento", colunas, linhas)

    parcelas = atualizar_de(
        conn,
        "core.parcela",
        "parcela_id",
        {"parcela_id": "BIGINT", "status": "VARCHAR(15)", "valor_pago": "NUMERIC(12,2)",
         "data_pagamento": "DATE"},
        [[p.parcela_id, p.status_parcela, p.valor, p.data_pagamento] for p in pagamentos],
    )

    amortizado: dict[int, object] = defaultdict(int)
    for p in pagamentos:
        amortizado[p.contrato_id] += p.amortizacao
    contratos = sorted(amortizado)
    atualizar_de(
        conn,
        "core.contrato",
        "contrato_id",
        {"contrato_id": "BIGINT", "amortizacao": "NUMERIC(12,2)"},
        [[c, amortizado[c]] for c in contratos],
        atribuicoes="saldo_devedor = greatest(alvo.saldo_devedor - t.amortizacao, 0)",
    )
    # Todas as parcelas pagas → contrato liquidado (FR-029a).
    liquidados = conn.execute(
        "UPDATE core.contrato AS c SET status = 'liquidado', saldo_devedor = 0 "
        "WHERE c.contrato_id = ANY(%s) AND c.status = 'ativo' AND NOT EXISTS ("
        "  SELECT 1 FROM core.parcela AS p WHERE p.contrato_id = c.contrato_id "
        "  AND p.status IN ('aberta', 'vencida'))",
        (contratos,),
    ).rowcount
    return {"pagamento": inseridos, "parcela": parcelas, "contrato": len(contratos) + liquidados}
