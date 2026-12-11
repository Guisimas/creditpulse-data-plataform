"""P3: conferência manual da gratuidade de 12 meses do Postgres B1MS (FR-004, FR-007).

Uso: `make spike-p3 COBERTO=sim CAPTURA=spikes/evidencias/bruto/P3-exec1-portal.png`
A captura bruta fica em `bruto/`; a versão tarjada entra em `spikes/evidencias/` com o mesmo nome.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from spikes import registro
from spikes.config import BRUTO, P3, RAIZ, agora, iso
from spikes.log import Log


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--coberto",
        choices=["sim", "nao"],
        required=True,
        help="o portal mostra o B1MS coberto pela oferta gratuita?",
    )
    parser.add_argument("--captura", required=True, help="captura do portal em bruto/")
    args = parser.parse_args(argv)

    numero = registro.proximo_numero(P3)
    log = Log(P3, numero)
    captura = (
        (RAIZ / args.captura).resolve()
        if not Path(args.captura).is_absolute()
        else Path(args.captura)
    )
    try:
        captura.relative_to(BRUTO.resolve())
    except ValueError:
        log.erro("a captura precisa estar em spikes/evidencias/bruto/")
        return 2
    if not captura.exists():
        log.erro("captura não encontrada", arquivo=captura.name)
        return 2

    momento = iso(agora())
    coberto = args.coberto == "sim"
    bloco = {
        "inicio": momento,
        "fim": momento,
        "metodo": "conferencia-portal",
        "sucesso": coberto,
        "metricas": {"coberto": 1 if coberto else 0},
        "evidencias": [f"spikes/evidencias/{captura.name}"],
    }
    if not coberto:
        bloco |= {
            "erro": "conta sem a oferta gratuita de 12 meses para o Postgres B1MS",
            "classe_erro": "plataforma",
        }
    resultado = registro.anexar_execucao(P3, bloco)
    log.info("gratuidade registrada", veredito=resultado["veredito"])
    if not coberto:
        log.aviso(
            "o servidor de banco será pago: crie-o só para a sonda, a V1 e a V3/V4 e rode "
            "`make spike-infra-down-banco` logo depois da V3 e da V4, com no máximo 8 horas de "
            "servidor somadas (FR-007)"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
