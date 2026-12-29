"""Pagamento marcado: paga uma parcela de um contrato escolhido e imprime quando foi gravado.

Uso: python -m simulator.pagamento_marcado --contrato ID

Mede a atualização ao vivo do painel: a gravação da tela mostra quando o saldo do segmento muda,
e este comando diz o horário do commit e o saldo esperado. Paga a próxima parcela `aberta` ainda
não vencida do contrato (pagamento antecipado, integral), que o simulador ao vivo não vai tocar
no dia corrente: ele só paga as parcelas que vencem no próprio dia. A chave de idempotência é
própria, para não colidir com a de um pagamento do simulador.

Usa o papel `simulador` (o único que grava o `core`). O saldo atual do segmento vem do `serving`
com o papel `powerbi_reader`, se a senha estiver no `.env`. Saída JSON em `stdout`; códigos: 0
sucesso, 1 falha, 2 pré-condição (contrato inexistente, inativo ou sem parcela a pagar).
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg

from simulator.aleatorio import NAMESPACE
from simulator.carteira import aplicar_pagamentos
from simulator.dominio.atraso import PlanoPagamento, amortizacoes, meio_de_pagamento
from simulator.dominio.propostas import instante
from simulator.fechamento import ultimo_dia_fechado
from simulator.log_json import Log

log = Log()


class PreCondicao(Exception):
    pass


def chave_marcada(contrato_id: int, numero: int) -> uuid.UUID:
    """Diferente da chave do simulador (`…:1`): nunca bate na UNIQUE de um pagamento dele."""
    return uuid.uuid5(NAMESPACE, f"{contrato_id}:{numero}:marcado")


def dia_corrente(conn: psycopg.Connection) -> date:
    ultimo = ultimo_dia_fechado(conn)
    return ultimo + timedelta(days=1) if ultimo else datetime.now(UTC).date()


def pagar(conn: psycopg.Connection, contrato_id: int, vencida: bool = False) -> dict[str, Any]:
    """Paga a próxima parcela não vencida, ou a vencida mais antiga; sem commit."""
    contrato = conn.execute(
        "SELECT co.status, co.saldo_devedor, co.valor_principal, co.taxa_juros_mensal, "
        "co.prazo_meses, co.data_contratacao, pr.modalidade, cl.uf "
        "FROM core.contrato co JOIN core.produto pr ON pr.produto_id = co.produto_id "
        "JOIN core.cliente cl ON cl.cliente_id = co.cliente_id WHERE co.contrato_id = %s "
        "FOR UPDATE OF co",
        [contrato_id],
    ).fetchone()
    if contrato is None:
        raise PreCondicao(f"contrato {contrato_id} não existe")
    status, saldo, principal, taxa, prazo, contratacao, modalidade, uf = contrato
    if status != "ativo":
        raise PreCondicao(f"contrato {contrato_id} não está ativo ({status})")
    dia = dia_corrente(conn)
    filtro = "status = 'vencida' AND data_vencimento < %s" if vencida \
        else "status = 'aberta' AND data_vencimento > %s"
    parcela = conn.execute(
        "SELECT parcela_id, numero, valor_parcela, data_vencimento FROM core.parcela "
        f"WHERE contrato_id = %s AND {filtro} ORDER BY numero LIMIT 1",
        [contrato_id, dia],
    ).fetchone()
    if parcela is None and vencida:
        raise PreCondicao(f"contrato {contrato_id} sem parcela vencida")
    if parcela is None:
        raise PreCondicao(f"contrato {contrato_id} sem parcela aberta a vencer depois de {dia}")
    parcela_id, numero, valor, vencimento = parcela
    amortizacao = amortizacoes(principal, taxa, prazo, contratacao)[numero - 1]
    plano = PlanoPagamento(
        parcela_id=parcela_id, contrato_id=contrato_id, numero=numero, valor=valor,
        meio=meio_de_pagamento(random.Random(contrato_id), modalidade),
        idempotency_key=chave_marcada(contrato_id, numero),
        pago_em=instante(dia, 12 * 3600),
        status_parcela="paga_atraso" if vencida else "paga", data_pagamento=dia,
        amortizacao=amortizacao,
    )
    aplicar_pagamentos(conn, [plano])
    (saldo_depois,) = conn.execute(
        "SELECT saldo_devedor FROM core.contrato WHERE contrato_id = %s", [contrato_id]
    ).fetchone()
    return {"contrato_id": contrato_id, "parcela": numero, "vencimento": vencimento.isoformat(),
            "valor_pago": str(valor), "amortizacao": str(Decimal(saldo) - saldo_depois),
            "saldo_contrato_antes": str(saldo), "saldo_contrato_depois": str(saldo_depois),
            "modalidade": modalidade, "uf": uf, "dia_simulado": dia.isoformat()}


def saldo_segmento(dsn_powerbi: str | None, modalidade: str, uf: str) -> Decimal | None:
    if not dsn_powerbi:
        return None
    try:
        with psycopg.connect(dsn_powerbi) as conn:
            linha = conn.execute(
                "SELECT saldo_total FROM serving.posicao_carteira "
                "WHERE modalidade = %s AND uf = %s",
                [modalidade, uf],
            ).fetchone()
    except psycopg.Error as erro:
        log.aviso("serving_indisponivel", f"{type(erro).__name__}"[:200])
        return None
    return linha[0] if linha else None


def executar(dsn_simulador: str, contrato_id: int, dsn_powerbi: str | None = None,
             vencida: bool = False) -> dict[str, Any]:
    with psycopg.connect(dsn_simulador) as conn:
        pago = pagar(conn, contrato_id, vencida)
        antes = saldo_segmento(dsn_powerbi, pago["modalidade"], pago["uf"])
        conn.commit()
    commit_em = datetime.now(UTC)
    esperado = None if antes is None else str(antes - Decimal(pago["amortizacao"]))
    resultado = {**pago, "commit_em": commit_em.isoformat(timespec="milliseconds"),
                 "saldo_segmento_antes": None if antes is None else str(antes),
                 "saldo_segmento_esperado": esperado}
    log.info("pagamento_marcado", contrato_id=contrato_id, parcela=pago["parcela"],
             commit_em=resultado["commit_em"], segmento=f"{pago['modalidade']}/{pago['uf']}")
    return resultado


def main(argv: list[str] | None = None) -> int:
    from db.conexao import PreCondicao as SemEnv
    from db.conexao import dsn_powerbi as montar_dsn_powerbi
    from db.conexao import dsn_simulador

    parser = argparse.ArgumentParser(prog="python -m simulator.pagamento_marcado")
    parser.add_argument("--contrato", type=int, required=True)
    args = parser.parse_args(argv)
    try:
        dsn = dsn_simulador()
    except SemEnv as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    try:
        dsn_powerbi = montar_dsn_powerbi()
    except SemEnv:
        dsn_powerbi = None
    try:
        resultado = executar(dsn, args.contrato, dsn_powerbi)
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except psycopg.Error as erro:
        log.erro("falha", f"{type(erro).__name__}: {erro}"[:300])
        return 1
    print(json.dumps(resultado, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
