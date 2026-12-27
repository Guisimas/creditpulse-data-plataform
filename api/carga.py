"""Carga mista na API e medição do p95 por duas fontes.

Uso: python -m api.carga [--minutos 10] [--rps 20] [--semente 7] [--saida ARQUIVO]

Roda na VM, contra a API em contêiner, com o simulador ao vivo e os jobs gravando. A mistura é
fixa por semente: 40% risco do cliente, 25% contrato, 15% carteira (metade com filtro), 15%
alertas, 5% saúde. Os ids saem de uma amostra do `serving` lida no início (papel `api_reader`).

O critério vale por endpoint (os quatro de dados e a saúde): p95 abaixo de 100 ms medido no
cliente (ponta a ponta) e no histograma do `/metrics` (`histogram_quantile` no Prometheus sobre a
janela da carga), e disponibilidade (respostas não 5xx sobre o total) de pelo menos 99%. Antes da
carga, cada endpoint de dados é chamado sem chave e com chave errada: todos precisam dar 401 sem
dado. Saída JSON em `stdout` e em `--saida` (padrão `docs/evidencias/fase-4/api-carga.json`; um
arquivo existente nunca é sobrescrito). A chave vem de `API_CHAVE_DEMO` e nunca é gravada.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import sys
import time
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from api.log_json import Log

RAIZ = Path(__file__).resolve().parent.parent
SAIDA_PADRAO = RAIZ / "docs" / "evidencias" / "fase-4" / "api-carga.json"
META_P95_MS = 100.0
META_DISPONIBILIDADE = 0.99
MISTURA = (("risco", 40), ("contrato", 25), ("carteira", 15), ("alertas", 15), ("saude", 5))
ROTAS = {"risco": "/v1/clientes/{cliente_id}/risco", "contrato": "/v1/contratos/{contrato_id}",
         "carteira": "/v1/carteira", "alertas": "/v1/alertas", "saude": "/health"}
MODALIDADES = ("pessoal", "consignado", "cartao")

log = Log()


@dataclass(frozen=True)
class Pedido:
    tipo: str
    caminho: str
    params: dict[str, str]

    @property
    def rota(self) -> str:
        return ROTAS[self.tipo]


@dataclass(frozen=True)
class Amostra:
    rota: str
    status: int  # 0 quando não houve resposta
    ms: float


def tipos(semente: int, n: int) -> list[str]:
    """A sequência de tipos de pedido, reproduzível pela semente."""
    rng = random.Random(semente)
    nomes, pesos = zip(*MISTURA, strict=True)
    return rng.choices(nomes, weights=pesos, k=n)


def pedidos(semente: int, n: int, clientes: Sequence[int], contratos: Sequence[int],
            ufs: Sequence[str]) -> list[Pedido]:
    rng = random.Random(semente + 1)
    saida = []
    for tipo in tipos(semente, n):
        if tipo == "risco":
            saida.append(Pedido(tipo, f"/v1/clientes/{rng.choice(clientes)}/risco", {}))
        elif tipo == "contrato":
            saida.append(Pedido(tipo, f"/v1/contratos/{rng.choice(contratos)}", {}))
        elif tipo == "carteira":
            filtro = {} if rng.random() < 0.5 else (
                {"modalidade": rng.choice(MODALIDADES)} if rng.random() < 0.5
                else {"modalidade": rng.choice(MODALIDADES), "uf": rng.choice(ufs)})
            saida.append(Pedido(tipo, "/v1/carteira", filtro))
        elif tipo == "alertas":
            saida.append(Pedido(tipo, "/v1/alertas", {"limite": "50"}))
        else:
            saida.append(Pedido(tipo, "/health", {}))
    return saida


def percentil(valores: Sequence[float], p: float) -> float | None:
    """Percentil pelo método do posto mais próximo."""
    if not valores:
        return None
    ordenados = sorted(valores)
    posto = max(1, -(-len(ordenados) * p // 100))
    return ordenados[int(posto) - 1]


def resumo(amostras: Sequence[Amostra]) -> dict[str, Any]:
    por_rota: dict[str, list[Amostra]] = defaultdict(list)
    for a in amostras:
        por_rota[a.rota].append(a)

    def bloco(lista: Sequence[Amostra]) -> dict[str, Any]:
        ms = [a.ms for a in lista if a.status]
        boas = sum(1 for a in lista if 0 < a.status < 500)
        return {"qtd": len(lista), "p50_ms": _r(percentil(ms, 50)), "p95_ms": _r(percentil(ms, 95)),
                "p99_ms": _r(percentil(ms, 99)), "max_ms": _r(max(ms, default=None)),
                "disponibilidade": round(boas / len(lista), 5) if lista else None,
                "codigos": dict(sorted(_contar(a.status for a in lista).items()))}

    return {"total": bloco(amostras),
            "por_rota": {rota: bloco(lista) for rota, lista in sorted(por_rota.items())}}


def _r(valor: float | None) -> float | None:
    return None if valor is None else round(valor, 2)


def _contar(valores) -> dict[str, int]:
    contagem: dict[str, int] = defaultdict(int)
    for v in valores:
        contagem[str(v)] += 1
    return dict(contagem)


def avaliar(cliente: dict[str, Any], prometheus: dict[str, float | None],
            sem_chave: list[dict[str, Any]]) -> dict[str, Any]:
    falhas = []
    for rota, bloco in cliente["por_rota"].items():
        if bloco["p95_ms"] is None or bloco["p95_ms"] >= META_P95_MS:
            falhas.append(f"{rota}: p95 no cliente {bloco['p95_ms']} ms")
        p95 = prometheus.get(rota)
        if p95 is None or p95 >= META_P95_MS:
            falhas.append(f"{rota}: p95 no Prometheus {p95} ms")
    disponibilidade = cliente["total"]["disponibilidade"]
    if disponibilidade is None or disponibilidade < META_DISPONIBILIDADE:
        falhas.append(f"disponibilidade {disponibilidade}")
    falhas += [f"{x['rota']} {x['caso']}: {x['status']}" for x in sem_chave if not x["ok"]]
    return {"ok": not falhas, "falhas": falhas}


# ---------------------------------------------------------------- execução


async def _medir(cliente, pedido: Pedido, chave: str) -> Amostra:
    inicio = time.perf_counter()
    try:
        resposta = await cliente.get(pedido.caminho, params=pedido.params,
                                     headers={"X-API-Key": chave})
        status = resposta.status_code
    except Exception:  # noqa: BLE001 - sem resposta conta como indisponível
        status = 0
    return Amostra(pedido.rota, status, (time.perf_counter() - inicio) * 1000)


async def carregar(base: str, chave: str, lista: Sequence[Pedido], rps: float) -> list[Amostra]:
    import httpx

    limites = httpx.Limits(max_connections=50, max_keepalive_connections=50)
    async with httpx.AsyncClient(base_url=base, timeout=5, limits=limites) as cliente:
        inicio = time.perf_counter()
        tarefas = []
        for i, pedido in enumerate(lista):
            atraso = inicio + i / rps - time.perf_counter()
            if atraso > 0:
                await asyncio.sleep(atraso)
            tarefas.append(asyncio.create_task(_medir(cliente, pedido, chave)))
        return list(await asyncio.gather(*tarefas))


async def conferir_sem_chave(base: str) -> list[dict[str, Any]]:
    import httpx

    casos = {"sem chave": {}, "chave errada": {"X-API-Key": "chave-invalida-de-teste"}}
    caminhos = {"/v1/clientes/{cliente_id}/risco": "/v1/clientes/1/risco",
                "/v1/contratos/{contrato_id}": "/v1/contratos/1", "/v1/carteira": "/v1/carteira",
                "/v1/alertas": "/v1/alertas"}
    resultado = []
    async with httpx.AsyncClient(base_url=base, timeout=5) as cliente:
        for rota, caminho in caminhos.items():
            for caso, cabecalhos in casos.items():
                r = await cliente.get(caminho, headers=cabecalhos)
                corpo = r.json() if r.headers.get("content-type", "").startswith(
                    "application/json") else {}
                resultado.append({"rota": rota, "caso": caso, "status": r.status_code,
                                  "ok": r.status_code == 401 and set(corpo) == {"erro"}})
    return resultado


def p95_prometheus(url: str, rotas: Sequence[str], minutos: float) -> dict[str, float | None]:
    import httpx

    janela = f"{max(1, round(minutos))}m"
    saida: dict[str, float | None] = {}
    for rota in rotas:
        consulta = ("histogram_quantile(0.95, sum by (le) (increase("
                    f'creditpulse_api_requisicao_segundos_bucket{{rota="{rota}",codigo=~"2.."}}'
                    f"[{janela}])))")
        try:
            r = httpx.get(f"{url.rstrip('/')}/api/v1/query", params={"query": consulta},
                          timeout=10)
            valores = r.json()["data"]["result"]
            saida[rota] = round(float(valores[0]["value"][1]) * 1000, 2) if valores else None
        except Exception as erro:  # noqa: BLE001 - registrado como ausente
            log.aviso("prometheus_indisponivel", type(erro).__name__, rota=rota)
            saida[rota] = None
    return saida


def amostrar_ids(dsn: str, n: int = 1000) -> tuple[list[int], list[int], list[str]]:
    import psycopg

    with psycopg.connect(dsn) as conn:
        clientes = [x for (x,) in conn.execute(
            "SELECT cliente_id FROM (SELECT DISTINCT cliente_id FROM serving.posicao_contrato) c "
            "ORDER BY random() LIMIT %s", [n])]
        contratos = [x for (x,) in conn.execute(
            "SELECT contrato_id FROM serving.posicao_contrato ORDER BY random() LIMIT %s", [n])]
        ufs = [x for (x,) in conn.execute("SELECT DISTINCT uf FROM serving.posicao_carteira")]
    return clientes, contratos, ufs or ["SP"]


def caminho_livre(caminho: Path, agora: datetime | None = None) -> Path:
    if not caminho.exists():
        return caminho
    marca = (agora or datetime.now(UTC)).strftime("%Y%m%dT%H%M%S")
    return caminho.with_name(f"{caminho.stem}-{marca}{caminho.suffix}")


def main(argv: list[str] | None = None) -> int:
    from db.conexao import PreCondicao, dsn_api, ler_env

    parser = argparse.ArgumentParser(prog="python -m api.carga")
    parser.add_argument("--minutos", type=float, default=10)
    parser.add_argument("--rps", type=float, default=20)
    parser.add_argument("--semente", type=int, default=7)
    parser.add_argument("--base", default=os.environ.get("API_BASE", "http://127.0.0.1:8000"))
    parser.add_argument("--prometheus",
                        default=os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:9090"))
    parser.add_argument("--saida", type=Path, default=SAIDA_PADRAO)
    args = parser.parse_args(argv)
    ambiente = {**ler_env(), **os.environ}
    chave = ambiente.get("API_CHAVE_DEMO")
    if not chave:
        log.erro("pre_condicao", "API_CHAVE_DEMO ausente: rode `make env`")
        return 2
    try:
        dsn = dsn_api()
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    clientes, contratos, ufs = amostrar_ids(dsn)
    if not clientes or not contratos:
        log.erro("pre_condicao", "serving sem contratos para amostrar")
        return 2
    n = int(args.minutos * 60 * args.rps)
    lista = pedidos(args.semente, n, clientes, contratos, ufs)
    sem_chave = asyncio.run(conferir_sem_chave(args.base))
    inicio = datetime.now(UTC)
    log.info("carga_iniciada", pedidos=n, rps=args.rps, minutos=args.minutos)
    amostras = asyncio.run(carregar(args.base, chave, lista, args.rps))
    fim = datetime.now(UTC)
    time.sleep(20)  # o Prometheus raspa a cada 15 s: espera a última raspagem da janela
    no_cliente = resumo(amostras)
    no_prometheus = p95_prometheus(args.prometheus, list(ROTAS.values()), args.minutos)
    resultado = {
        "inicio": inicio.isoformat(timespec="seconds"), "fim": fim.isoformat(timespec="seconds"),
        "parametros": {"minutos": args.minutos, "rps": args.rps, "semente": args.semente,
                       "mistura": dict(MISTURA), "amostra_clientes": len(clientes),
                       "amostra_contratos": len(contratos)},
        "meta": {"p95_ms": META_P95_MS, "disponibilidade": META_DISPONIBILIDADE},
        "cliente": no_cliente,
        "prometheus_p95_ms": no_prometheus,
        "sem_chave": sem_chave,
    }
    resultado |= avaliar(no_cliente, no_prometheus, sem_chave)
    texto = json.dumps(resultado, ensure_ascii=False, indent=2)
    print(texto)
    destino = caminho_livre(args.saida)
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text(texto + "\n", encoding="utf-8")
    log.info("carga_concluida", ok=resultado["ok"], saida=str(destino))
    return 0 if resultado["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
