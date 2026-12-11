"""V4: memória da stack local com a V3 rodando em paralelo (FR-014, SC-006).

Amostra `docker stats` a cada 10 s por `--duracao-s` (padrão 30 min) e grava um CSV; calcula o
pico por serviço e a soma dos picos (limite 8 GiB), confere `OOMKilled` e o estado de cada
contêiner e registra à parte o limite de memória da VM do Docker/WSL.

Uso: python -m spikes.verificacoes.v4 [--duracao-s 1800] [--intervalo-s 10]
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import time
import urllib.request

from spikes import registro
from spikes.config import V4, agora, iso, nome_evidencia
from spikes.ferramentas import FalhaDeFerramenta, rodar
from spikes.log import Log
from spikes.verificacoes.comum import guardar_evidencia

PROJETO = "creditpulse"
LIMITE_MIB = 8 * 1024
_UNIDADES = {
    "b": 1 / 1024**2,
    "kib": 1 / 1024,
    "kb": 1 / 1024,
    "mib": 1,
    "mb": 1,
    "gib": 1024,
    "gb": 1024,
}


def para_mib(texto: str) -> float:
    """`512.3MiB` → 512.3; `1.2GiB` → 1228.8."""
    achado = re.match(r"\s*([\d.]+)\s*([a-zA-Z]+)", texto)
    if not achado:
        return 0.0
    return float(achado.group(1)) * _UNIDADES.get(achado.group(2).lower(), 0.0)


def conteineres() -> list[str]:
    saida = rodar(
        [
            "docker",
            "ps",
            "-a",
            "--filter",
            f"label=com.docker.compose.project={PROJETO}",
            "--format",
            "{{.Names}}",
        ]
    ).stdout
    return [nome for nome in saida.split() if nome]


def amostrar() -> list[dict]:
    saida = rodar(["docker", "stats", "--no-stream", "--format", "{{json .}}"]).stdout
    amostras = []
    for linha in saida.splitlines():
        dados = json.loads(linha)
        if not dados.get("Name", "").startswith(f"{PROJETO}-"):
            continue
        uso = dados["MemUsage"].split("/")[0]
        amostras.append({"servico": dados["Name"], "mem_mib": round(para_mib(uso), 1)})
    return amostras


def v3_em_paralelo() -> bool:
    """O conector da V3 existe (rodando ou pausado pela própria V3)."""
    try:
        with urllib.request.urlopen(
            "http://localhost:8083/connectors/spike-cdc/status", timeout=5
        ) as resposta:
            return json.loads(resposta.read())["connector"]["state"] in {"RUNNING", "PAUSED"}
    except OSError:
        return False


def resumir(linhas: list[dict]) -> dict[str, float]:
    picos: dict[str, float] = {}
    for linha in linhas:
        picos[linha["servico"]] = max(picos.get(linha["servico"], 0.0), linha["mem_mib"])
    return picos


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duracao-s", type=int, default=1800)
    parser.add_argument("--intervalo-s", type=int, default=10)
    args = parser.parse_args(argv)

    numero = registro.proximo_numero(V4)
    log = Log(V4, numero)
    inicio = iso(agora())
    try:
        nomes = conteineres()
        if not nomes:
            log.erro("stack local desligada: rode make up")
            return 2
        linhas: list[dict] = []
        rodadas = rodadas_com_v3 = 0
        fim = time.monotonic() + args.duracao_s
        while time.monotonic() < fim:
            momento = iso(agora())
            linhas += [{"momento": momento, **a} for a in amostrar()]
            rodadas += 1
            rodadas_com_v3 += v3_em_paralelo()
            time.sleep(args.intervalo_s)
        if not rodadas_com_v3:
            log.aviso("a V3 não rodou durante a medição: o FR-014 pede a V3 em paralelo")
        estados = json.loads(rodar(["docker", "inspect", *nomes]).stdout)
        memoria_vm = int(rodar(["docker", "info", "--format", "{{.MemTotal}}"]).stdout.strip())
    except FalhaDeFerramenta as erro:
        log.erro("erro de configuração", detalhe=str(erro))
        return 2

    csv_memoria = nome_evidencia(V4, numero, "memoria", "csv")
    csv_memoria.parent.mkdir(parents=True, exist_ok=True)
    with csv_memoria.open("w", newline="", encoding="utf-8") as arquivo:
        escritor = csv.DictWriter(arquivo, fieldnames=["momento", "servico", "mem_mib"])
        escritor.writeheader()
        escritor.writerows(linhas)

    picos = resumir(linhas)
    soma = round(sum(picos.values()), 1)
    encerrados = [
        e["Name"].lstrip("/")
        for e in estados
        if e["State"].get("OOMKilled") or e["State"].get("Status") != "running"
    ]
    resumo = {
        "picos_mib": picos,
        "soma_picos_mib": soma,
        "limite_mib": LIMITE_MIB,
        "memoria_vm_mib": round(memoria_vm / 1024**2),
        "conteineres_parados_ou_oom": encerrados,
        "rodadas": rodadas,
        "rodadas_com_v3": rodadas_com_v3,
        "amostras": len(linhas),
    }
    evidencia_resumo = guardar_evidencia(V4, numero, "picos", resumo)
    metricas = {
        f"pico_{n.removeprefix(PROJETO + '-').replace('-', '_')}_mib": v for n, v in picos.items()
    }
    metricas |= {
        "soma_picos_mib": soma,
        "memoria_vm_mib": resumo["memoria_vm_mib"],
        "conteineres_encerrados": len(encerrados),
        "rodadas_com_v3": rodadas_com_v3,
        "rodadas": rodadas,
        "amostras": len(linhas),
    }
    bloco = {
        "inicio": inicio,
        "fim": iso(agora()),
        "metodo": "docker-stats",
        "sucesso": soma <= LIMITE_MIB and not encerrados,
        "metricas": metricas,
        "evidencias": [f"spikes/evidencias/{csv_memoria.name}", evidencia_resumo],
    }
    if not bloco["sucesso"]:
        problemas = []
        if soma > LIMITE_MIB:
            problemas.append(f"soma dos picos {soma} MiB acima de {LIMITE_MIB} MiB")
        if encerrados:
            problemas.append(f"contêineres encerrados: {', '.join(encerrados)}")
        bloco |= {"erro": "; ".join(problemas), "classe_erro": "plataforma"}
    reg = registro.anexar_execucao(V4, bloco)
    log.info("execução registrada", soma_picos_mib=soma, veredito=reg["veredito"])
    return 0 if bloco["sucesso"] else 1


if __name__ == "__main__":
    sys.exit(main())
