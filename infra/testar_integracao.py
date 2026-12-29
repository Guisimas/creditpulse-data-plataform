"""Roda os testes de integração em partes, cada uma num processo, com a divisão do CI.

Uso: python -m infra.testar_integracao [PARTE ...]

As partes não podem dividir o mesmo processo: `test_streaming.py` confere um banco recém-carregado,
e `test_replay_igualdade.py` simula dias novos e também precisa começar do histórico. A lista vem do
`ci.yml`, para não existirem duas.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import yaml

RAIZ = Path(__file__).resolve().parents[1]


def partes() -> dict[str, list[str]]:
    ci = yaml.safe_load((RAIZ / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))
    return {p["parte"]: p["testes"].split()
            for p in ci["jobs"]["integracao"]["strategy"]["matrix"]["include"]}


def main(argv: list[str]) -> int:
    todas = partes()
    if desconhecidas := set(argv) - set(todas):
        print(f"parte desconhecida: {', '.join(sorted(desconhecidas))}; há {', '.join(todas)}",
              file=sys.stderr)
        return 2
    falhas = []
    for nome in argv or todas:
        print(f"== {nome}", flush=True)
        if subprocess.run([sys.executable, "-m", "pytest", "-m", "integracao", *todas[nome]],
                          cwd=RAIZ).returncode:
            falhas.append(nome)
    print(f"== partes com falha: {', '.join(falhas) or 'nenhuma'}")
    return 1 if falhas else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
