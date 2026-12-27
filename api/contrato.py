"""Contrato da API versionado: `contracts/api/openapi.json`.

Uso: python -m api.contrato --gerar | --conferir

`--gerar` regenera o arquivo a partir da aplicação (depois de mudar um modelo ou uma rota de
propósito); `--conferir` sai com 1 se o OpenAPI gerado for diferente do versionado (CI).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from api.config import Config
from api.log_json import Log

RAIZ = Path(__file__).resolve().parent.parent
ARQUIVO = RAIZ / "contracts" / "api" / "openapi.json"

log = Log()


def gerar() -> dict[str, Any]:
    """O OpenAPI da aplicação, sem conectar ao banco."""
    from api.app import criar

    return criar(Config(dsn="", chaves_sha256=frozenset())).openapi()


def texto(documento: dict[str, Any]) -> str:
    return json.dumps(documento, ensure_ascii=False, indent=2, sort_keys=True) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m api.contrato")
    grupo = parser.add_mutually_exclusive_group(required=True)
    grupo.add_argument("--gerar", action="store_true")
    grupo.add_argument("--conferir", action="store_true")
    args = parser.parse_args(argv)
    atual = texto(gerar())
    if args.gerar:
        ARQUIVO.parent.mkdir(parents=True, exist_ok=True)
        ARQUIVO.write_text(atual, encoding="utf-8", newline="\n")
        log.info("contrato_gerado", arquivo=ARQUIVO.relative_to(RAIZ).as_posix())
        return 0
    versionado = ARQUIVO.read_text(encoding="utf-8") if ARQUIVO.exists() else ""
    if versionado != atual:
        log.erro("contrato_divergente", "o OpenAPI gerado difere do versionado: rode "
                 "`make api-contrato` se a mudança for de propósito e revise o diff",
                 arquivo=ARQUIVO.relative_to(RAIZ).as_posix())
        return 1
    log.info("contrato_conferido", arquivo=ARQUIVO.relative_to(RAIZ).as_posix())
    return 0


if __name__ == "__main__":
    sys.exit(main())
