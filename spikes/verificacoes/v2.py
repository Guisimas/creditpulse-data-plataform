"""V2: leitura do Parquet de teste no ADLS pelo Databricks (FR-016, SC-004, SC-010).

Roda só com a janela de acesso amplo fechada. Compara contagem e soma com `esperado.json` e
confere que a partição `data=` é igual à coluna `data` nas 1.000 linhas.

Uso: python -m spikes.verificacoes.v2 [--resultado arquivo.json]
"""

from __future__ import annotations

import argparse
import sys
from decimal import Decimal

from spikes import janelas, registro
from spikes.config import DADOS, V2, ler_json
from spikes.ferramentas import FalhaDeFerramenta
from spikes.higienizar import mascarar
from spikes.log import Log
from spikes.verificacoes.comum import (
    guardar_evidencia,
    metodos_para_rodar,
    resultado_do_notebook,
)


def comparar(metricas: dict, esperado: dict) -> dict:
    lidas = int(metricas.get("linhas_lidas", -1))
    soma = Decimal(str(metricas.get("soma_valor", "0")))
    return {
        "linhas_esperadas": esperado["linhas"],
        "linhas_lidas": lidas,
        "soma_esperada": esperado["soma_valor"],
        "soma_lida": str(soma),
        "linhas_particao_ok": int(metricas.get("linhas_particao_ok", -1)),
        "igual": lidas == esperado["linhas"]
        and soma == Decimal(esperado["soma_valor"])
        and int(metricas.get("linhas_particao_ok", -1)) == esperado["linhas"],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--resultado", default="")
    args = parser.parse_args(argv)

    numero = registro.proximo_numero(V2)
    log = Log(V2, numero)
    if janelas.janela_aberta():
        log.erro("a V2 roda com a janela de acesso amplo fechada (FR-009, SC-010)")
        return 2
    esperado = ler_json(DADOS / "esperado.json")
    if not esperado:
        log.erro("esperado.json ausente: rode make seed-spike")
        return 2
    try:
        resultado = resultado_do_notebook(
            "v2_leitura", {"metodos": ",".join(metodos_para_rodar(V2))}, args.resultado or None
        )
    except FalhaDeFerramenta as erro:
        log.erro("erro de configuração", detalhe=mascarar(str(erro)))
        return 2

    saida = guardar_evidencia(V2, numero, "saida-notebook", resultado)
    classe_invalida = resultado.get("credencial_invalida")
    if classe_invalida != "autorizacao":
        log.aviso("credencial inválida não deu erro de autorização", classe=classe_invalida)

    codigo = 1
    for tentativa in resultado["tentativas"]:
        bloco = dict(tentativa)
        bloco["evidencias"] = [saida]
        metricas = {
            k: float(v)
            for k, v in tentativa.get("metricas", {}).items()
            if str(v).replace(".", "", 1).lstrip("-").isdigit()
        }
        metricas["credencial_invalida_autorizacao"] = (
            1.0 if classe_invalida == "autorizacao" else 0.0
        )
        bloco["metricas"] = metricas
        if tentativa["sucesso"]:
            comparacao = comparar(tentativa.get("metricas", {}), esperado)
            atual = registro.proximo_numero(V2)
            bloco["evidencias"].append(guardar_evidencia(V2, atual, "comparacao", comparacao))
            if not comparacao["igual"]:
                bloco |= {
                    "sucesso": False,
                    "classe_erro": "dados",
                    "erro": f"leitura diferente do esperado: {comparacao}",
                }
            else:
                codigo = 0
        reg = registro.anexar_execucao(V2, bloco)
        log.info(
            "execução registrada",
            metodo=bloco["metodo"],
            sucesso=bloco["sucesso"],
            veredito=reg["veredito"],
        )
    return codigo


if __name__ == "__main__":
    sys.exit(main())
