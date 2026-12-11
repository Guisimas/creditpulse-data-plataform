"""CLI do simulador (contracts/comandos.md, seção "Simulador").

    python -m simulator seed [--config CAMINHO] [--semente N] [--limpar]
    python -m simulator live [--config CAMINHO] [--ritmo R] [--segundos-por-dia S] [--max-minutos M]

Saída: 0 sucesso; 1 falha; 2 pré-condição (configuração inválida, `.env` ausente, banco com
dados de outra carga, ao vivo sem histórico).
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

import psycopg

from db.conexao import PreCondicao, dsn_admin, dsn_simulador, ler_env
from simulator import historico
from simulator.banco import Banco
from simulator.configuracao import ConfigInvalida, carregar
from simulator.log_json import Log

log = Log()


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m simulator")
    sub = parser.add_subparsers(dest="comando", required=True)

    seed = sub.add_parser("seed", help="carga histórica determinística")
    seed.add_argument("--config", type=Path)
    seed.add_argument("--semente", type=int)
    seed.add_argument("--limpar", action="store_true", help="apaga o core antes de carregar")

    live = sub.add_parser("live", help="modo ao vivo, depois do histórico")
    live.add_argument("--config", type=Path)
    live.add_argument("--ritmo", type=float, dest="ritmo_originacao")
    live.add_argument("--segundos-por-dia", type=float, dest="segundos_por_dia")
    live.add_argument("--max-minutos", type=float, dest="max_minutos")
    return parser


def _seed(args: argparse.Namespace) -> int:
    cfg = carregar(args.config, os.environ, {"semente": args.semente})
    valores = ler_env()
    if args.limpar:
        historico.limpar(dsn_admin(valores), log)
    banco = Banco(dsn_simulador(valores), log)
    try:
        historico.executar(cfg, banco, log)
    finally:
        banco.fechar()
    return 0


def _live(args: argparse.Namespace) -> int:
    from simulator import ao_vivo

    opcoes = {
        "ritmo_originacao": args.ritmo_originacao,
        "segundos_por_dia": args.segundos_por_dia,
        "max_minutos": args.max_minutos,
    }
    cfg = carregar(args.config, os.environ, opcoes)
    banco = Banco(dsn_simulador(ler_env()), log)
    try:
        ao_vivo.executar(cfg, banco, log)
    finally:
        banco.fechar()
    return 0


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return _seed(args) if args.comando == "seed" else _live(args)
    except ConfigInvalida as erro:
        log.erro("configuracao_invalida", str(erro), campo=erro.campo)
        return 2
    except (PreCondicao, historico.CargaRecusada) as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except KeyboardInterrupt:
        log.aviso("interrompido", "parado pelo operador")
        return 0
    except psycopg.Error as erro:
        log.erro("falha_banco", str(erro).strip().splitlines()[0] if str(erro).strip() else "")
        return 1


if __name__ == "__main__":
    sys.exit(main())
