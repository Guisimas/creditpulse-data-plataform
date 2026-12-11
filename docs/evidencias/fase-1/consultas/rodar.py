"""Roda uma consulta de evidência no banco `oltp` como administrador e imprime o resultado.

Uso (da raiz do repositório, depois de `make env`):

    uv run python docs/evidencias/fase-1/consultas/rodar.py <arquivo.sql> [...]
"""

from __future__ import annotations

import sys
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))

from db.conexao import dsn_admin  # noqa: E402


def main(caminhos: list[str]) -> None:
    with psycopg.connect(dsn_admin()) as conn:
        for caminho in caminhos:
            cur = conn.execute(Path(caminho).read_text(encoding="utf-8"))
            colunas = [c.name for c in cur.description]
            print(f"-- {Path(caminho).name}")
            print(" | ".join(colunas))
            for linha in cur.fetchall():
                print(" | ".join(str(v) for v in linha))
            print()


if __name__ == "__main__":
    main(sys.argv[1:])
