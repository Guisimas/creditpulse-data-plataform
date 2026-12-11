"""Modo ao vivo: um dia simulado por `segundos_por_dia` segundos reais (FR-025, FR-026; R14).

Para cada dia:

1. monta o plano do dia a partir do estado que não muda durante o próprio dia: a originação até
   o orçamento de `ritmo_originacao × segundos_por_dia` linhas e os pagamentos das parcelas que
   vencem (ou foram pagas) no dia, agrupados em lotes;
2. aplica as operações espalhadas uniformemente pelo minuto, cada uma numa transação que também
   grava o ponto de controle `simulador.progresso` (um religamento continua da próxima operação);
3. no fim do minuto, fecha o dia (`fechamento.fechar_dia`).

Os dias seguem uma grade fixa de tempo (o início do dia k é `T0 + k × segundos_por_dia`), então
atrasos de uma operação não se acumulam. Para no Ctrl+C (SIGINT) ou ao fechar o número de dias
que cabe na duração máxima (`max_minutos`, ou `duracao_max_s` nos testes).
"""

from __future__ import annotations

import math
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

import psycopg

from simulator.banco import Banco
from simulator.carteira import aplicar_pagamentos, clientes_elegiveis, parcelas_em_aberto
from simulator.configuracao import fim_do_historico
from simulator.dominio import price
from simulator.dominio.atraso import PlanoPagamento, pagamentos_do_dia
from simulator.dominio.clientes import NovoCliente
from simulator.dominio.propostas import SEGUNDOS_DIA, Originador, PlanoProposta, inicio_do_dia
from simulator.fechamento import fechar_dia, ultimo_dia_fechado
from simulator.historico import CargaRecusada, produtos
from simulator.log_json import Log


@dataclass(frozen=True)
class Operacao:
    deslocamento_s: float  # quando aplicar, a partir do início do dia
    proposta: PlanoProposta | None = None
    pagamentos: tuple[PlanoPagamento, ...] = field(default_factory=tuple)


def linhas_da_proposta(p: PlanoProposta) -> int:
    """Linhas do `core` que a originação desta proposta insere ou altera (eventos de CDC)."""
    linhas = 2  # proposta em análise + decisão
    if p.cliente_novo:
        linhas += 1
    if p.aprovada:
        linhas += 1 + p.prazo_meses
    return linhas


def planejar_dia(
    conn: psycopg.Connection, cfg: Mapping[str, Any], dia: date
) -> list[Operacao]:
    a = cfg["ao_vivo"]
    segundos = float(a["segundos_por_dia"])
    orcamento = max(1, round(a["ritmo_originacao"] * segundos))
    originacao = Originador(cfg, dia, clientes_elegiveis(conn, dia)).plano_por_orcamento(
        orcamento, linhas_da_proposta
    )
    inicio = inicio_do_dia(dia)
    operacoes = [
        Operacao((p.criado_em - inicio).total_seconds() / SEGUNDOS_DIA * segundos, proposta=p)
        for p in originacao
    ]
    pagamentos = pagamentos_do_dia(
        cfg, dia, parcelas_em_aberto(conn, dia, cfg["atraso"]["atraso_maximo_dias"])
    )
    lotes = min(len(pagamentos), max(1, math.floor(segundos)))
    for k in range(lotes):
        lote = tuple(pagamentos[k::lotes])
        operacoes.append(Operacao((k + 0.5) * segundos / lotes, pagamentos=lote))
    # Ordem estável (o índice da operação é o ponto de controle): instante, originação antes de
    # pagamento, e a ordem do plano nos empates (o `sorted` é estável).
    return sorted(operacoes, key=lambda o: (o.deslocamento_s, o.proposta is None))


def _aplicar_proposta(
    conn: psycopg.Connection, p: PlanoProposta, produto_id: Mapping[str, int]
) -> int:
    linhas = 0
    if isinstance(p.cliente, NovoCliente):
        c = p.cliente
        existente = conn.execute(
            "SELECT cliente_id FROM core.cliente WHERE cpf = %s", (c.cpf,)
        ).fetchone()
        if existente:
            cliente_id = existente[0]
        else:
            cliente_id = conn.execute(
                "INSERT INTO core.cliente (cpf, nome, data_nascimento, uf, municipio, "
                "renda_mensal, score_bureau) VALUES (%s, %s, %s, %s, %s, %s, %s) "
                "RETURNING cliente_id",
                (c.cpf, c.nome, c.data_nascimento, c.uf, c.municipio, c.renda_mensal,
                 c.score_bureau),
            ).fetchone()[0]
            linhas += 1
    else:
        cliente_id = p.cliente.cliente_id
    produto = produto_id[p.modalidade]
    proposta_id = conn.execute(
        "INSERT INTO core.proposta (cliente_id, produto_id, dispositivo_id, canal, "
        "valor_solicitado, prazo_meses, status, criado_em) "
        "VALUES (%s, %s, %s, %s, %s, %s, 'em_analise', %s) RETURNING proposta_id",
        (cliente_id, produto, p.dispositivo_id, p.canal, p.valor_solicitado, p.prazo_meses,
         p.criado_em),
    ).fetchone()[0]
    conn.execute(
        "UPDATE core.proposta SET status = %s, motivo_recusa = %s, decidido_em = %s "
        "WHERE proposta_id = %s",
        (p.status, p.motivo_recusa, p.decidido_em, proposta_id),
    )
    linhas += 2
    if p.aprovada:
        contratacao = p.decidido_em.date()
        contrato_id = conn.execute(
            "INSERT INTO core.contrato (proposta_id, cliente_id, produto_id, valor_principal, "
            "taxa_juros_mensal, prazo_meses, data_contratacao, saldo_devedor, status) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'ativo') RETURNING contrato_id",
            (proposta_id, cliente_id, produto, p.valor_solicitado, p.taxa_juros_mensal,
             p.prazo_meses, contratacao, p.valor_solicitado),
        ).fetchone()[0]
        parcelas = [
            (contrato_id, item.numero, item.vencimento, item.valor)
            for item in price.parcelas(
                p.valor_solicitado, p.taxa_juros_mensal, p.prazo_meses, contratacao
            )
        ]
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO core.parcela (contrato_id, numero, data_vencimento, valor_parcela, "
                "valor_pago, status) VALUES (%s, %s, %s, %s, 0, 'aberta')",
                parcelas,
            )
        linhas += 1 + len(parcelas)
    return linhas


def _aplicar(
    conn: psycopg.Connection,
    dia: date,
    indice: int,
    operacao: Operacao,
    produto_id: Mapping[str, int],
) -> tuple[str, int] | None:
    """Aplica a operação `indice` do dia com o ponto de controle; None se já estava aplicada."""
    registro = conn.execute(
        "SELECT operacoes_aplicadas FROM simulador.progresso "
        "WHERE data_referencia = %s FOR UPDATE",
        (dia,),
    ).fetchone()
    if (registro[0] if registro else 0) != indice:
        return None
    if operacao.proposta is not None:
        resultado = ("originacao", _aplicar_proposta(conn, operacao.proposta, produto_id))
    else:
        linhas = aplicar_pagamentos(conn, operacao.pagamentos)
        resultado = ("pagamento", sum(linhas.values()))
    conn.execute(
        "INSERT INTO simulador.progresso (data_referencia, operacoes_aplicadas) VALUES (%s, %s) "
        "ON CONFLICT (data_referencia) DO UPDATE "
        "SET operacoes_aplicadas = EXCLUDED.operacoes_aplicadas, atualizado_em = now()",
        (dia, indice + 1),
    )
    return resultado


def _preparar(conn: psycopg.Connection, cfg: Mapping[str, Any]) -> date:
    registro = conn.execute("SELECT 1 FROM simulador.execucao WHERE id = 1").fetchone()
    ultimo = ultimo_dia_fechado(conn)
    if registro is None or ultimo is None or ultimo < fim_do_historico(cfg):
        raise CargaRecusada("o ao vivo exige o histórico carregado: rode `make seed` antes")
    return ultimo


def executar(
    cfg: Mapping[str, Any],
    banco: Banco,
    log: Log | None = None,
    duracao_max_s: float | None = None,
    ao_aplicar_operacao: Callable[[date, int], None] | None = None,
) -> dict[str, Any]:
    """Roda o ao vivo até a duração máxima ou o Ctrl+C; devolve os dias fechados."""
    log = log or Log()
    a = cfg["ao_vivo"]
    segundos = float(a["segundos_por_dia"])
    limite_s = duracao_max_s if duracao_max_s is not None else a["max_minutos"] * 60
    max_dias = max(1, math.floor(limite_s / segundos + 1e-9))

    banco.executar(lambda conn: _preparar(conn, cfg))
    produto_id = banco.executar(produtos)
    fechados: list[date] = []
    motivo = "max_minutos"
    t0 = time.monotonic()
    try:
        while len(fechados) < max_dias:
            inicio_dia = t0 + len(fechados) * segundos
            dia = banco.executar(lambda conn: ultimo_dia_fechado(conn) + timedelta(days=1))
            operacoes = banco.executar(lambda conn, d=dia: planejar_dia(conn, cfg, d))
            aplicadas = banco.executar(
                lambda conn, d=dia: (conn.execute(
                    "SELECT operacoes_aplicadas FROM simulador.progresso "
                    "WHERE data_referencia = %s", (d,)
                ).fetchone() or (0,))[0]
            )
            if aplicadas:
                log.info("dia_retomado", data_referencia=dia, operacao=aplicadas)
            linhas = {"originacao": 0, "pagamento": 0}
            for indice in range(aplicadas, len(operacoes)):
                operacao = operacoes[indice]
                espera = inicio_dia + operacao.deslocamento_s - time.monotonic()
                if espera > 0:
                    time.sleep(espera)
                resultado = banco.executar(
                    lambda conn, d=dia, i=indice, o=operacao: _aplicar(conn, d, i, o, produto_id),
                    data_referencia=dia,
                    operacao=indice,
                )
                if resultado:
                    linhas[resultado[0]] += resultado[1]
                if ao_aplicar_operacao:
                    ao_aplicar_operacao(dia, indice)
            espera = inicio_dia + segundos - time.monotonic()
            if espera > 0:
                time.sleep(espera)

            def fechar(conn: psycopg.Connection, d: date = dia) -> int:
                if ultimo_dia_fechado(conn) >= d:  # já fechado numa tentativa anterior
                    return 0
                return sum(fechar_dia(conn, d, cfg["atraso"]["dias_baixa_prejuizo"]).values())

            linhas_fechamento = banco.executar(fechar, data_referencia=dia)
            duracao = max(time.monotonic() - inicio_dia, 1e-6)
            fechados.append(dia)
            log.info(
                "minuto_ao_vivo",
                data_referencia=dia,
                linhas_originacao=linhas["originacao"],
                ritmo_medido=round(linhas["originacao"] / duracao, 2),
                ritmo_configurado=a["ritmo_originacao"],
                linhas_pagamento=linhas["pagamento"],
                linhas_fechamento=linhas_fechamento,
                duracao_s=round(duracao, 2),
            )
    except KeyboardInterrupt:
        motivo = "sinal"
    log.info("ao_vivo_encerrado", motivo=motivo, dias_fechados=len(fechados))
    return {"motivo": motivo, "dias_fechados": fechados}
