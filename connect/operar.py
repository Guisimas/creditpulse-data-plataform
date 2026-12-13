"""Operação da captura (FR-010 a FR-014, FR-030; research C3).

Uso:
    python -m connect.operar up [--esperar-retrato]
    python -m connect.operar status
    python -m connect.operar down [--tolerante]
    python -m connect.operar slot [--remover]

Política de sessão (Clarifications da spec, 2026-12-12): o `down` remove o conector e o slot; a
sessão seguinte começa com tópicos vazios e refaz o retrato inicial. Uma sobra de slot inativo sem
conector registrado é removida no `up`.

Saída: 0 sucesso, 1 falha, 2 pré-condição não atendida.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.request
from pathlib import Path

from connect import slot as slot_mod
from connect.connect_api import CONECTOR, Connect, ErroConnect
from connect.log_json import Log

CONFIG = Path(__file__).resolve().parent / "creditpulse-cdc.json"
METRICAS_URL = os.environ.get("CONNECT_METRICAS_URL", "http://127.0.0.1:9404/metrics")
_RETRATO = re.compile(
    r'^debezium_metrics_snapshotcompleted\{[^}]*context="snapshot"[^}]*\}\s+(\S+)', re.MULTILINE
)

log = Log("connect")


class PreCondicao(RuntimeError):
    pass


def carregar_config(caminho: Path = CONFIG) -> dict[str, str]:
    return json.loads(caminho.read_text(encoding="utf-8"))


def _dsn() -> str:
    from db.conexao import PreCondicao as PreCondicaoDb
    from db.conexao import dsn_debezium

    try:
        return dsn_debezium()
    except PreCondicaoDb as erro:
        raise PreCondicao(str(erro)) from erro


def retrato_concluido(texto_metricas: str) -> bool:
    achado = _RETRATO.search(texto_metricas)
    return bool(achado) and float(achado.group(1)) >= 1.0


def esperar_retrato(url: str = METRICAS_URL, timeout_s: float = 3600) -> float:
    inicio = time.monotonic()
    while time.monotonic() - inicio < timeout_s:
        try:
            with urllib.request.urlopen(url, timeout=10) as resposta:
                if retrato_concluido(resposta.read().decode()):
                    return time.monotonic() - inicio
        except OSError:
            pass
        time.sleep(5)
    raise TimeoutError(f"retrato não terminou em {timeout_s:.0f} s")


# ------------------------------------------------------------------ subcomandos


def up(
    connect: Connect,
    dsn: str,
    esperar: bool = False,
    config: dict[str, str] | None = None,
    admin: object | None = None,
    registro_url: str | None = None,
    metricas_url: str = METRICAS_URL,
) -> int:
    """Liga a captura. Os parâmetros opcionais só existem para os testes de integração."""
    from connect import topicos
    from contracts.__main__ import registrar
    from contracts.registro import Registro

    if not connect.disponivel():
        raise PreCondicao("Kafka Connect fora do ar: rode `make up`")
    # `is None`: o AdminClient tem `__len__` (fila vazia = 0) e seria falso num `or`.
    admin = topicos.admin_padrao() if admin is None else admin
    plano = topicos.sincronizar(admin, topicos.carregar())
    if plano.erros:
        return 1
    registrar(Registro(registro_url))

    if connect.existe():
        if not slot_mod.medir(dsn).existe:
            # Com posições salvas e sem slot, o Debezium criaria um slot novo no LSN atual e
            # abriria uma lacuna silenciosa (edge case "slot ausente" da spec).
            raise PreCondicao(
                f"conector registrado, mas o slot {slot_mod.SLOT} sumiu: há lacuna possível. "
                "Rode `make down` e `make up` para uma sessão nova (retrato refeito)"
            )
        log.info("conector_existente", "conector já registrado: só reaplica a configuração",
                 conector=CONECTOR)
    else:
        estado = slot_mod.medir(dsn)
        if estado.existe and estado.ativo:
            raise PreCondicao(
                f"slot {slot_mod.SLOT} ativo sem o conector registrado: outro consumidor está "
                "lendo; investigue antes de continuar"
            )
        if estado.existe:
            slot_mod.remover(dsn)
            log.aviso("slot_antigo_removido", "sobra de sessão anterior; o retrato será refeito",
                      slot=slot_mod.SLOT, retido_bytes=estado.retido_bytes)
    connect.configurar(config or carregar_config())
    log.info("conector_registrado", conector=CONECTOR)
    rodando = connect.esperar_rodando()
    log.info("conector_rodando", conector=CONECTOR, estado=rodando["conector"])
    if esperar:
        duracao = esperar_retrato(metricas_url)
        log.info("retrato_concluido", duracao_s=round(duracao, 1),
                 confirmed_flush_lsn=slot_mod.medir(dsn).confirmed_flush_lsn)
    return 0


def status(connect: Connect, dsn: str) -> int:
    estado = connect.estado() if connect.disponivel() else None
    slot = slot_mod.medir(dsn)
    try:
        with urllib.request.urlopen(METRICAS_URL, timeout=5) as resposta:
            retrato = retrato_concluido(resposta.read().decode())
    except OSError:
        retrato = None
    saida = {
        "conector": estado,
        "slot": slot.como_dict(),
        "retrato_concluido": retrato,
    }
    print(json.dumps(saida, indent=2, ensure_ascii=False))
    if estado is None:
        log.aviso("conector_ausente", conector=CONECTOR)
        return 1
    if estado["motivo"]:
        log.erro("conector_falhou", conector=CONECTOR, estado=estado["conector"],
                 motivo=estado["motivo"])
        return 1
    return 0


def down(connect: Connect, dsn: str | None, tolerante: bool = False) -> int:
    try:
        if connect.disponivel() and connect.remover():
            connect.esperar_removido()
            log.info("conector_removido", conector=CONECTOR)
    except ErroConnect as erro:
        if not tolerante:
            raise
        log.aviso("conector_nao_removido", str(erro))
    try:
        if dsn is None:
            raise PreCondicao("sem credencial do debezium no .env")
        tentativas = slot_mod.remover(dsn)
        log.info("slot_removido", slot=slot_mod.SLOT, tentativas=tentativas)
        return 0
    except Exception as erro:
        if not tolerante:
            raise
        log.aviso("slot_nao_removido", "remova depois com `make slot-remover`",
                  slot=slot_mod.SLOT, erro=f"{type(erro).__name__}: {erro}"[:300])
        return 0


def slot(dsn: str, remover_slot: bool) -> int:
    estado = slot_mod.medir(dsn)
    print(json.dumps(estado.como_dict(), indent=2))
    if not remover_slot or not estado.existe:
        return 0
    if estado.ativo:
        raise PreCondicao(f"slot {slot_mod.SLOT} ativo: rode `make cdc-down` primeiro")
    tentativas = slot_mod.remover(dsn, timeout_s=5)
    log.info("slot_removido", slot=slot_mod.SLOT, tentativas=tentativas)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m connect.operar")
    sub = parser.add_subparsers(dest="comando", required=True)
    p_up = sub.add_parser("up")
    p_up.add_argument("--esperar-retrato", action="store_true")
    sub.add_parser("status")
    p_down = sub.add_parser("down")
    p_down.add_argument("--tolerante", action="store_true")
    p_slot = sub.add_parser("slot")
    p_slot.add_argument("--remover", action="store_true")
    args = parser.parse_args(argv)

    connect = Connect()
    try:
        if args.comando == "down":
            try:
                dsn = _dsn()
            except PreCondicao:
                if not args.tolerante:
                    raise
                dsn = None
            return down(connect, dsn, args.tolerante)
        dsn = _dsn()
        if args.comando == "up":
            return up(connect, dsn, args.esperar_retrato)
        if args.comando == "status":
            return status(connect, dsn)
        return slot(dsn, args.remover)
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except slot_mod.SlotAtivo as erro:
        log.erro("slot_nao_removido", str(erro), slot=slot_mod.SLOT)
        return 1
    except ErroConnect as erro:
        log.erro("conector_falhou", str(erro), conector=CONECTOR)
        return 1
    except Exception as erro:
        log.erro(f"{args.comando}_falhou", f"{type(erro).__name__}: {erro}"[:800])
        return 1


if __name__ == "__main__":
    sys.exit(main())
