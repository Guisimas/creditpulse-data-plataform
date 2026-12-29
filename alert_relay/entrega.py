"""Tempo de entrega dos alertas ao canal, duplicidade e invariante dos resumos.

Uso: python -m alert_relay.entrega [--saida ARQUIVO]

Por alerta enviado, mede dois tempos, ambos até `enviado_em` (o horário da mensagem no canal):

- **envio** (o critério, meta de 30 s): desde `gravado_em`, o instante em que o alerta ficou no
  `serving`; para um resumo, o maior `gravado_em` dos alertas dele. Cobre o relay, o Event Grid, a
  Function e o canal, inclusive a espera do resumo;
- **ponta a ponta** (registrado, sem meta): desde a origem, o commit do evento que disparou o
  alerta. Inclui o processamento em streaming antes do alerta.

A origem de cada tipo:

- `FAIXA_ATRASO` (pelo resumo): o maior `detectado_em` dos alertas do resumo, que já é o commit do
  fechamento;
- `VELOCITY_CHECK`: o maior `commit_em` de `valido.core.proposta` entre as propostas da entidade
  (CPF mascarado ou dispositivo) com `criado_em` dentro da janela do alerta;
- `CONCENTRACAO`: o maior `commit_em` de `valido.core.contrato` entre os contratos do segmento
  (UF do cliente e modalidade do produto) com `data_contratacao` antes do fim da janela.

Confere também: nenhum `mensagem_id` repetido entre alertas individuais e resumos; para todo dia,
a soma de `qtd_contratos` dos resumos enviados igual ao número de `FAIXA_ATRASO` enviados; nenhum
alerta `pendente` ou `enviando`. Lê o `serving` com a conexão de administrador do `.env` (as colunas
de envio ficam fora dos papéis de leitura) e os tópicos `valido.core.*` (ferramenta de medição).
Nenhum CPF sai do processo: o cliente só é usado para calcular a máscara.

Saída JSON em `stdout` e em `--saida` (padrão `docs/evidencias/fase-4/alertas-entrega.json`; um
arquivo existente nunca é sobrescrito, o novo ganha o horário no nome). Saída 0 só se `ok`.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from alert_relay.log_json import Log

RAIZ = Path(__file__).resolve().parent.parent
SAIDA_PADRAO = RAIZ / "docs" / "evidencias" / "fase-4" / "alertas-entrega.json"
PRODUTOS = RAIZ / "flink" / "src" / "main" / "resources" / "produtos.csv"
META_S = 30.0
Linha = Mapping[str, Any]

log = Log()


def mascarar_cpf(cpf: str | None) -> str | None:
    """Mesma máscara do processamento em streaming (`***.456.789-**`)."""
    if cpf is None:
        return None
    digitos = "".join(c for c in cpf if c.isdigit())
    if len(digitos) != 11:
        return "***.***.***-**"
    return f"***.{digitos[3:6]}.{digitos[6:9]}-**"


def _utc(momento: Any) -> datetime:
    if isinstance(momento, datetime):
        return momento if momento.tzinfo else momento.replace(tzinfo=UTC)
    return datetime.fromisoformat(str(momento).replace("Z", "+00:00"))


def _dia(valor: Any) -> date:
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    if isinstance(valor, int):
        return date(1970, 1, 1) + timedelta(days=valor)
    return date.fromisoformat(str(valor)[:10])


def percentil(valores: Sequence[float], p: float) -> float | None:
    """Percentil pelo método do posto mais próximo."""
    if not valores:
        return None
    ordenados = sorted(valores)
    posto = max(1, -(-len(ordenados) * p // 100))
    return ordenados[int(posto) - 1]


# ---------------------------------------------------------------- origem por tipo


class Origens:
    def __init__(self, propostas: Iterable[Linha], contratos: Iterable[Linha],
                 clientes: Iterable[Linha], produtos: Mapping[int, str]) -> None:
        mascara: dict[int, str | None] = {}
        uf: dict[int, str] = {}
        for c in clientes:
            if c.get("op") == "d":
                continue
            mascara.setdefault(int(c["cliente_id"]), mascarar_cpf(c.get("cpf")))
            uf.setdefault(int(c["cliente_id"]), str(c.get("uf")))
        self.propostas = [
            (mascara.get(int(p["cliente_id"])), str(p["dispositivo_id"]), _utc(p["criado_em"]),
             _utc(p["commit_em"]))
            for p in propostas if p.get("op") == "c"
        ]
        self.contratos = [
            (f"{uf.get(int(c['cliente_id']))}/{produtos.get(int(c['produto_id']))}",
             _dia(c["data_contratacao"]), _utc(c["commit_em"]))
            for c in contratos if c.get("op") in ("c", "r")
        ]

    def velocity(self, alerta: Mapping[str, Any]) -> datetime | None:
        inicio, fim = _utc(alerta["janela_inicio"]), _utc(alerta["janela_fim"])
        entidade = alerta["entidade_id"]
        chave = 0 if alerta["entidade_tipo"] == "cpf" else 1
        commits = [commit for cpf, dispositivo, criado, commit in self.propostas
                   if (cpf, dispositivo)[chave] == entidade and inicio <= criado < fim]
        return max(commits, default=None)

    def concentracao(self, alerta: Mapping[str, Any]) -> datetime | None:
        fim = _dia(_utc(alerta["janela_fim"]))
        commits = [commit for segmento, dia, commit in self.contratos
                   if segmento == alerta["entidade_id"] and dia < fim]
        return max(commits, default=None)


# ---------------------------------------------------------------- cálculo


def _segundos(inicio: datetime, fim: Any) -> float:
    return round((_utc(fim) - inicio).total_seconds(), 3)


def _estatisticas(valores: Sequence[float]) -> dict[str, Any]:
    return {"p50_s": percentil(valores, 50), "p95_s": percentil(valores, 95),
            "max_s": max(valores, default=None)}


def calcular(alertas: Sequence[Mapping[str, Any]], resumos: Sequence[Mapping[str, Any]],
             origens: Origens) -> dict[str, Any]:
    envio: dict[str, list[float]] = defaultdict(list)
    ponta: dict[str, list[float]] = defaultdict(list)
    acima: list[dict[str, Any]] = []
    ponta_acima: list[dict[str, Any]] = []
    sem_origem: list[str] = []

    def medir(tipo: str, ident: dict[str, Any], enviado_em: Any, gravado_em: Any,
              origem: datetime | None) -> None:
        segundos = _segundos(_utc(gravado_em), enviado_em)
        envio[tipo].append(segundos)
        if segundos > META_S:
            acima.append({**ident, "tipo": tipo, "segundos": segundos})
        if origem is None:
            sem_origem.append(next(iter(ident.values())))
            return
        total = _segundos(origem, enviado_em)
        ponta[tipo].append(total)
        if total > META_S:
            ponta_acima.append({**ident, "tipo": tipo, "segundos": total})

    for a in alertas:
        if a["status_envio"] != "enviado" or a["tipo"] == "FAIXA_ATRASO":
            continue
        origem = origens.velocity(a) if a["tipo"] == "VELOCITY_CHECK" else origens.concentracao(a)
        medir(a["tipo"], {"alerta_id": str(a["alerta_id"])}, a["enviado_em"], a["gravado_em"],
              origem)

    por_resumo: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for a in alertas:
        if a["tipo"] == "FAIXA_ATRASO" and a.get("resumo_id"):
            por_resumo[str(a["resumo_id"])].append(a)
    for r in resumos:
        if r["status_envio"] != "enviado":
            continue
        membros = [a for a in por_resumo[str(r["resumo_id"])] if a["status_envio"] == "enviado"]
        if not membros:
            sem_origem.append(str(r["resumo_id"]))
            continue
        origem = max(_utc(a["detectado_em"]) for a in membros)
        gravado = max(_utc(a["gravado_em"]) for a in membros)
        medir("FAIXA_ATRASO", {"resumo_id": str(r["resumo_id"])}, r["enviado_em"], gravado,
              origem)

    mensagens = [str(a["mensagem_id"]) for a in alertas
                 if a["tipo"] != "FAIXA_ATRASO" and a.get("mensagem_id")]
    mensagens += [str(r["mensagem_id"]) for r in resumos if r.get("mensagem_id")]
    duplicados = sorted(m for m, n in Counter(mensagens).items() if n > 1)

    soma: Counter[str] = Counter()
    for r in resumos:
        if r["status_envio"] == "enviado":
            soma[_dia(r["data_referencia"]).isoformat()] += int(r["qtd_contratos"])
    faixas: Counter[str] = Counter()
    for a in alertas:
        if a["tipo"] == "FAIXA_ATRASO" and a["status_envio"] == "enviado":
            faixas[_dia((a.get("metricas") or {}).get("data_referencia")
                        or a["detectado_em"]).isoformat()] += 1
    invariante = [{"data_referencia": dia, "soma_resumos": soma[dia], "alertas": faixas[dia]}
                  for dia in sorted(set(soma) | set(faixas)) if soma[dia] != faixas[dia]]

    status = Counter(a["status_envio"] for a in alertas)
    motivos = Counter(a["motivo"] for a in alertas if a["status_envio"] == "falhou")
    por_tipo = {
        tipo: {"qtd": len(v), "envio": _estatisticas(v),
               "ponta_a_ponta": {"qtd": len(ponta[tipo]), **_estatisticas(ponta[tipo])}}
        for tipo, v in sorted(envio.items())
    }
    resultado = {
        "meta_s": META_S,
        "criterio": "envio: alerta gravado no serving até a mensagem no canal",
        "por_tipo": por_tipo,
        "acima_da_meta": sorted(acima, key=lambda x: -x["segundos"]),
        "ponta_a_ponta_acima_de_30_s": sorted(ponta_acima, key=lambda x: -x["segundos"]),
        "sem_origem": sem_origem,
        "mensagens_duplicadas": duplicados,
        "invariante_resumos": {"ok": not invariante, "divergencias": invariante},
        "status_envio": dict(sorted(status.items())),
        "motivos_falha": dict(sorted((str(k), v) for k, v in motivos.items())),
        "resumos": {"total": len(resumos),
                    "enviados": sum(1 for r in resumos if r["status_envio"] == "enviado"),
                    "complementos": sum(1 for r in resumos if int(r["complemento"]) > 0)},
    }
    # A ponta a ponta e a falta de origem ficam registradas, sem reprovar: a meta é a do envio.
    resultado["ok"] = (
        not acima and not duplicados and not invariante
        and status.get("pendente", 0) == 0 and status.get("enviando", 0) == 0
        and motivos.get("envio_incerto", 0) == 0 and motivos.get("nao_entregue", 0) == 0
    )
    return resultado


# ---------------------------------------------------------------- leitura


def ler_serving(dsn: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    import psycopg
    from psycopg.rows import dict_row

    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        conn.read_only = True
        alertas = conn.execute(
            "SELECT alerta_id::TEXT AS alerta_id, tipo, entidade_tipo, entidade_id, metricas, "
            "janela_inicio, janela_fim, detectado_em, gravado_em, status_envio, enviado_em, "
            "mensagem_id, "
            "resumo_id::TEXT AS resumo_id, motivo FROM serving.alerta"
        ).fetchall()
        resumos = conn.execute(
            "SELECT resumo_id::TEXT AS resumo_id, data_referencia, complemento, qtd_contratos, "
            "status_envio, enviado_em, mensagem_id FROM serving.resumo_envio"
        ).fetchall()
    return alertas, resumos


def ler_topico(bootstrap: str, url_registro: str, topico: str) -> list[dict[str, Any]]:
    """Lê o tópico inteiro, do começo até o último offset de cada partição."""
    from confluent_kafka import Consumer, TopicPartition

    from alert_relay.consumidor import decodificador

    decodificar = decodificador(url_registro)
    consumidor = Consumer({"bootstrap.servers": bootstrap, "group.id": "medicao-entrega",
                           "enable.auto.commit": False, "isolation.level": "read_committed"})
    try:
        particoes = consumidor.list_topics(topico, timeout=10).topics[topico].partitions
        fins: dict[int, int] = {}
        atribuir = []
        for p in particoes:
            baixo, alto = consumidor.get_watermark_offsets(TopicPartition(topico, p), timeout=10)
            if alto > baixo:
                fins[p] = alto
                atribuir.append(TopicPartition(topico, p, baixo))
        consumidor.assign(atribuir)
        valores: list[dict[str, Any]] = []
        while fins:
            msg = consumidor.poll(5)
            if msg is None:
                break
            if msg.error() or msg.value() is None:
                continue
            valores.append(decodificar(msg.value()))
            if msg.offset() + 1 >= fins.get(msg.partition(), 0):
                fins.pop(msg.partition(), None)
        return valores
    finally:
        consumidor.close()


def ler_produtos(caminho: Path = PRODUTOS) -> dict[int, str]:
    with caminho.open(encoding="utf-8") as arquivo:
        return {int(linha["produto_id"]): linha["modalidade"] for linha in csv.DictReader(arquivo)}


def caminho_livre(caminho: Path, agora: datetime | None = None) -> Path:
    """Evidência antiga nunca é sobrescrita: o arquivo novo ganha o horário no nome."""
    if not caminho.exists():
        return caminho
    marca = (agora or datetime.now(UTC)).strftime("%Y%m%dT%H%M%S")
    return caminho.with_name(f"{caminho.stem}-{marca}{caminho.suffix}")


def medir(dsn: str) -> dict[str, Any]:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092")
    registro = os.environ.get("CONTRATOS_REGISTRO", "http://127.0.0.1:18081")
    alertas, resumos = ler_serving(dsn)
    origens = Origens(ler_topico(bootstrap, registro, "valido.core.proposta"),
                      ler_topico(bootstrap, registro, "valido.core.contrato"),
                      ler_topico(bootstrap, registro, "valido.core.cliente"), ler_produtos())
    return {"medido_em": datetime.now(UTC).isoformat(timespec="seconds"),
            **calcular(alertas, resumos, origens)}


def main(argv: list[str] | None = None) -> int:
    from db.conexao import PreCondicao, dsn_admin_serving

    parser = argparse.ArgumentParser(prog="python -m alert_relay.entrega")
    parser.add_argument("--saida", type=Path, default=SAIDA_PADRAO)
    args = parser.parse_args(argv)
    try:
        dsn = dsn_admin_serving()
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    resultado = medir(dsn)
    texto = json.dumps(resultado, ensure_ascii=False, indent=2, default=str)
    print(texto)
    destino = caminho_livre(args.saida)
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text(texto + "\n", encoding="utf-8")
    log.info("entrega_medida", ok=resultado["ok"], saida=str(destino))
    return 0 if resultado["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
