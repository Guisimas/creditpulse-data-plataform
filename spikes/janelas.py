"""Janelas de acesso amplo ao banco (FR-009, SC-010).

Cada janela dura no máximo 60 minutos e só existe para a sonda de rede ao banco ou para a V1.
Uma janela que passa de 60 minutos é registrada como violação, e as execuções da V1 feitas
depois do minuto 60 são descartadas.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from spikes import registro
from spikes.config import RESULTADOS, V1, agora, gravar_json, iso, ler_iso, ler_json
from spikes.log import Log

MOTIVOS = ("sonda-banco", V1)
LIMITE = timedelta(minutes=60)


class JanelaInvalida(ValueError):
    """Operação de janela fora das regras do FR-009."""


def _arquivo(diretorio: Path | None) -> Path:
    return (diretorio or RESULTADOS) / "janelas.json"


def carregar(diretorio: Path | None = None) -> list[dict[str, Any]]:
    return ler_json(_arquivo(diretorio), {"janelas": []})["janelas"]


def _salvar(janelas: list[dict[str, Any]], diretorio: Path | None) -> None:
    gravar_json(_arquivo(diretorio), {"janelas": janelas})


def janela_aberta(agora_: datetime | None = None, diretorio: Path | None = None) -> dict | None:
    """A janela sem fechamento, se houver (mesmo que já tenha passado de 60 minutos)."""
    abertas = [j for j in carregar(diretorio) if not j.get("fechada_em")]
    return abertas[0] if abertas else None


def janela_aberta_agora(
    motivo: str | None = None, agora_: datetime | None = None, diretorio: Path | None = None
) -> dict | None:
    """A janela aberta e ainda dentro dos 60 minutos, com o motivo pedido (se informado)."""
    momento = agora_ or agora()
    janela = janela_aberta(momento, diretorio)
    if janela is None or momento - ler_iso(janela["aberta_em"]) > LIMITE:
        return None
    if motivo and janela["motivo"] != motivo:
        return None
    return janela


def abrir(motivo: str, agora_: datetime | None = None, diretorio: Path | None = None) -> dict:
    if motivo not in MOTIVOS:
        raise JanelaInvalida(f"motivo {motivo!r} fora de {MOTIVOS}")
    janelas = carregar(diretorio)
    if any(not j.get("fechada_em") for j in janelas):
        raise JanelaInvalida("já existe uma janela aberta; feche-a antes de abrir outra")
    janela = {
        "aberta_em": iso(agora_ or agora()),
        "fechada_em": None,
        "motivo": motivo,
        "duracao_min": None,
        "violacao": False,
    }
    janelas.append(janela)
    _salvar(janelas, diretorio)
    return janela


def fechar(agora_: datetime | None = None, diretorio: Path | None = None) -> dict:
    janelas = carregar(diretorio)
    abertas = [j for j in janelas if not j.get("fechada_em")]
    if not abertas:
        raise JanelaInvalida("nenhuma janela aberta")
    janela = abertas[0]
    momento = agora_ or agora()
    duracao = momento - ler_iso(janela["aberta_em"])
    janela["fechada_em"] = iso(momento)
    janela["duracao_min"] = round(duracao.total_seconds() / 60, 1)
    janela["violacao"] = duracao > LIMITE
    if janela["violacao"] and janela["motivo"] == V1:
        limite = iso(ler_iso(janela["aberta_em"]) + LIMITE)
        janela["execucoes_descartadas"] = registro.descartar_execucoes_apos(
            V1, limite, diretorio, ate=janela["fechada_em"]
        )
    _salvar(janelas, diretorio)
    return janela


def violacoes(agora_: datetime | None = None, diretorio: Path | None = None) -> list[dict]:
    """Janelas fechadas acima de 60 min e janelas abertas além do limite."""
    momento = agora_ or agora()
    achadas = []
    for janela in carregar(diretorio):
        if janela.get("violacao"):
            achadas.append(janela)
        elif not janela.get("fechada_em") and momento - ler_iso(janela["aberta_em"]) > LIMITE:
            achadas.append(janela)
    return achadas


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="acao", required=True)
    sub.add_parser("abrir").add_argument("motivo", choices=MOTIVOS)
    sub.add_parser("fechar")
    sub.add_parser("status")
    args = parser.parse_args(argv)
    log = Log()
    try:
        if args.acao == "abrir":
            janela = abrir(args.motivo)
            log.info("janela aberta: feche em até 60 minutos", **janela)
        elif args.acao == "fechar":
            janela = fechar()
            if janela["violacao"]:
                log.erro("janela passou de 60 minutos (SC-010 reprovado nesta janela)", **janela)
                return 1
            log.info("janela fechada", **janela)
        else:
            log.info("janelas", aberta=janela_aberta(), violacoes=len(violacoes()))
    except JanelaInvalida as erro:
        log.erro(str(erro))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
