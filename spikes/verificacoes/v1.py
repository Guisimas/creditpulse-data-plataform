"""V1 (gravação no serving) e sonda de rede (FR-002, FR-009, FR-018, FR-020, SC-003).

Uso:
  python -m spikes.verificacoes.v1 sonda [--conta-verificada sim|nao] [--resultado arquivo.json]
  python -m spikes.verificacoes.v1 escrita [--resultado arquivo.json]

Ambas só rodam dentro de uma janela de acesso amplo aberta com o motivo correspondente.
"""

from __future__ import annotations

import argparse
import sys
import uuid
from decimal import Decimal

from spikes import janelas, registro
from spikes.config import RESULTADOS, V1, gravar_json, ler_json
from spikes.ferramentas import FalhaDeFerramenta, conectar
from spikes.higienizar import mascarar
from spikes.log import Log
from spikes.verificacoes.comum import (
    guardar_evidencia,
    metodos_para_rodar,
    resultado_do_notebook,
)

NAMESPACE = uuid.UUID("6f1c2a4e-0b7d-4c55-9a3e-1d2c3b4a5f60")  # o mesmo do notebook
VALOR = Decimal("123.45")
SONDA = RESULTADOS / "sonda-rede.json"


def sonda(conta_verificada: str, arquivo: str | None) -> int:
    log = Log("sonda-rede")
    if not janelas.janela_aberta_agora("sonda-banco"):
        log.erro("abra a janela antes: make spike-acesso-amplo-on MOTIVO=sonda-banco")
        return 2
    resultado = resultado_do_notebook("sonda_rede", {"conta_verificada": conta_verificada}, arquivo)
    historico = ler_json(SONDA, {"execucoes": []})
    registro_sonda = {
        "numero": len(historico["execucoes"]) + 1,
        "inicio": resultado["inicio"],
        "fim": resultado["fim"],
        "conta_verificada": resultado["conta_verificada"],
    }
    for alvo in ("postgres", "adls"):
        dados = resultado[alvo]
        registro_sonda[alvo] = {
            "dns": dados["dns"],
            "tcp": dados["tcp"],
            "ms": dados.get("ms"),
            "erro": mascarar(dados["erro"]) if dados.get("erro") else None,
        }
    historico["execucoes"].append(registro_sonda)
    gravar_json(SONDA, historico)
    log.info(
        "sonda registrada",
        postgres_tcp=registro_sonda["postgres"]["tcp"],
        adls_tcp=registro_sonda["adls"]["tcp"],
    )
    if not registro_sonda["adls"]["tcp"]:
        log.aviso("ADLS bloqueado: V2 tende a ser reprovada por rede e o ADR segue o FR-017")
    return 0


def conferir_linha(metodo: str) -> tuple[bool, dict]:
    """A linha do método existe uma única vez e com os mesmos valores (SC-003)."""
    identificador = str(uuid.uuid5(NAMESPACE, metodo))
    with conectar("serving") as conexao:
        linhas = conexao.execute(
            "SELECT id::text, valor, origem FROM spike.teste_escrita WHERE id = %s",
            (identificador,),
        ).fetchall()
    consulta = {
        "linhas_encontradas": len(linhas),
        "valor": str(linhas[0][1]) if linhas else None,
        "origem": linhas[0][2] if linhas else None,
    }
    ok = len(linhas) == 1 and linhas[0][1] == VALOR and linhas[0][2] == metodo
    return ok, consulta


def escrita(arquivo: str | None) -> int:
    numero = registro.proximo_numero(V1)
    log = Log(V1, numero)
    if not janelas.janela_aberta_agora(V1):
        log.erro("abra a janela antes: make spike-acesso-amplo-on MOTIVO=V1-escrita-serving")
        return 2
    metodos = metodos_para_rodar(V1)
    resultado = resultado_do_notebook("v1_escrita", {"metodos": ",".join(metodos)}, arquivo)
    saida = guardar_evidencia(V1, numero, "saida-notebook", resultado)
    codigo = 1
    for tentativa in resultado["tentativas"]:
        bloco = dict(tentativa)
        bloco["evidencias"] = [saida]
        if tentativa["sucesso"]:
            ok, consulta = conferir_linha(tentativa["metodo"])
            numero_atual = registro.proximo_numero(V1)
            bloco["evidencias"].append(guardar_evidencia(V1, numero_atual, "consulta", consulta))
            bloco["metricas"] = {
                **tentativa.get("metricas", {}),
                "linhas_encontradas": consulta["linhas_encontradas"],
            }
            if not ok:
                bloco |= {
                    "sucesso": False,
                    "classe_erro": "dados",
                    "erro": f"linha diferente da enviada ou duplicada: {consulta}",
                }
            else:
                codigo = 0
        reg = registro.anexar_execucao(V1, bloco)
        log.info(
            "execução registrada",
            metodo=bloco["metodo"],
            sucesso=bloco["sucesso"],
            veredito=reg["veredito"],
        )
    return codigo


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="acao", required=True)
    p_sonda = sub.add_parser("sonda")
    p_sonda.add_argument("--conta-verificada", choices=["sim", "nao"], default="nao")
    p_sonda.add_argument("--resultado", default="")
    sub.add_parser("escrita").add_argument("--resultado", default="")
    args = parser.parse_args(argv)
    try:
        if args.acao == "sonda":
            return sonda(args.conta_verificada, args.resultado or None)
        return escrita(args.resultado or None)
    except FalhaDeFerramenta as erro:
        Log(V1).erro("erro de configuração", detalhe=mascarar(str(erro)))
        return 2


if __name__ == "__main__":
    sys.exit(main())
