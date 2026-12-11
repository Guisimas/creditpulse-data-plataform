"""Fechamento do dia simulado (FR-024, FR-029a).

Na transação de quem chama: marca como `vencida` as parcelas abertas com vencimento até o dia,
baixa como prejuízo os contratos com parcela vencida há mais de `dias_baixa_prejuizo` dias e
insere o dia no calendário operacional. Nenhuma regra usa o relógio real.
"""

from __future__ import annotations

from datetime import date, timedelta

import psycopg


def fechar_dia(conn: psycopg.Connection, dia: date, dias_baixa_prejuizo: int) -> dict[str, int]:
    vencidas = conn.execute(
        "UPDATE core.parcela SET status = 'vencida' "
        "WHERE status = 'aberta' AND data_vencimento <= %s",
        (dia,),
    ).rowcount
    baixados = conn.execute(
        "UPDATE core.contrato AS c SET status = 'baixado_prejuizo' "
        "WHERE c.status = 'ativo' AND EXISTS ("
        "  SELECT 1 FROM core.parcela AS p WHERE p.contrato_id = c.contrato_id "
        "  AND p.status = 'vencida' AND p.data_vencimento < %s)",
        (dia - timedelta(days=dias_baixa_prejuizo),),
    ).rowcount
    conn.execute("INSERT INTO core.calendario_operacional (data_referencia) VALUES (%s)", (dia,))
    return {"parcelas_vencidas": vencidas, "contratos_baixados": baixados, "calendario": 1}


def ultimo_dia_fechado(conn: psycopg.Connection) -> date | None:
    consulta = "SELECT max(data_referencia) FROM core.calendario_operacional"
    return conn.execute(consulta).fetchone()[0]
