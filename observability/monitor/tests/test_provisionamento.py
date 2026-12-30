"""O painel e os alertas versionados: completos, com os limites certos e sem destino externo."""

from __future__ import annotations

import re

import pytest

from connect.slot import LIMITE_AVISO
from flink.latencia import META_P95_MS
from flink.operar import ATIVOS
from observability.monitor.metricas import METRICAS
from observability.monitor.tests.provisionados import (
    GRAFANA,
    RAIZ,
    expressao,
    expressoes,
    paineis,
    painel,
    regras,
)

# alerta → (comparação, limite, por quanto tempo, sem dado, âncora)
CONTRATO = {
    "lag_alto": ("gte", 1000, "5m", "NoData", "lag-alto"),
    "conector_parado": ("lt", 1, "1m", "Alerting", "conector-parado"),
    "dlq_alta": ("gt", 0.5, "0s", "NoData", "dlq-crescendo"),
    "carga_diaria_atrasada": ("gte", 1, "0s", "NoData", "carga-diaria-atrasada"),
    "regra_ampla_esquecida": ("gte", 1, "0s", "NoData", "regra-ampla-esquecida"),
    "slot_crescendo": ("gte", LIMITE_AVISO, "1m", "NoData", "slot-de-replicacao"),
    "job_fora": ("lt", len(ATIVOS), "1m", "Alerting", "job-do-flink"),
    "checkpoint_atrasado": ("gt", 60, "30s", "NoData", "job-do-flink"),
}


def _ancoras() -> set[str]:
    texto = (RAIZ / "docs" / "runbook.md").read_text(encoding="utf-8")
    titulos = re.findall(r"^#+ (.+)$", texto, re.M)
    acentos = str.maketrans("áàâãéêíóôõúç", "aaaaeeiooouc")
    exatas = {re.sub(r"[^\w\- ]", "", t.lower()).replace(" ", "-") for t in titulos}
    return exatas | {a.translate(acentos) for a in exatas}


@pytest.mark.parametrize("uid", CONTRATO)
def test_alerta_segue_o_contrato(uid):
    comparacao, limite, por, sem_dado, ancora = CONTRATO[uid]
    regra = regras()[uid]
    condicao = next(d for d in regra["data"] if d["refId"] == regra["condition"])["model"]
    assert condicao["conditions"][0]["evaluator"] == {"type": comparacao, "params": [limite]}
    assert (regra["for"], regra["noDataState"]) == (por, sem_dado)
    assert regra["labels"]["severidade"] in ("critico", "aviso")
    anotacoes = regra["annotations"]
    assert anotacoes["resumo"] and anotacoes["descricao"] and "values.A" in anotacoes["valor"]
    assert anotacoes["runbook"] == f"docs/runbook.md#{ancora}"
    assert ancora in _ancoras()


def test_sao_exatamente_os_oito_alertas():
    assert set(regras()) == set(CONTRATO)


def test_nenhum_destino_externo():
    arquivos = [p for p in GRAFANA.rglob("*") if p.is_file()]
    assert {p.parent.name for p in arquivos} == {"datasources", "dashboards", "alerting"}
    for arquivo in arquivos:
        texto = arquivo.read_text(encoding="utf-8").lower()
        for proibido in ("contactpoints", "webhook", "discord", "receiver", "smtp"):
            assert proibido not in texto, (arquivo.name, proibido)


# Indicadores com meta: título do painel → trecho da meta que o título mostra.
COM_META = {
    "Ponta a ponta, p95": f"< {META_P95_MS // 1000} s",
    "Debezium, p95": "< 1 s",
    "Lag do Flink": "< 1.000",
    "Eventos perdidos": "0",
    "Duplicidades": "0",
    "API, p95": "< 100 ms",
    "Disponibilidade da API": "99%",
    "Carga diária": "até as 8h",
    "Taxa de DLQ": "< 0,5%",
}
INFORMATIVOS = (
    "Última reconciliação", "Reprovados por regra", "Última carga diária", "Mensagens por segundo",
    "Idade de cada tabela", "Jobs do Flink", "Idade do último checkpoint", "Reinícios dos jobs",
    "Conector do Debezium", "WAL retido", "Relay dos alertas", "Metaspace", "Respondendo",
    "Coleta do monitor", "Replay", "Última gravação no oltp", "Envios da Function",
    "Estado dos alertas", "Horário da última carga", "Estado da última carga",
    "Dias processados na última carga", "Regra ampla do firewall",
)


@pytest.mark.parametrize(("titulo", "meta"), COM_META.items())
def test_indicador_mostra_valor_meta_e_situacao(titulo, meta):
    p = painel(titulo)
    assert f"meta: {meta}" in p["title"]
    assert len(p["fieldConfig"]["defaults"]["thresholds"]["steps"]) == 2, "dentro e fora"


def test_todos_os_componentes_estao_no_painel():
    for titulo in INFORMATIVOS:
        assert painel(titulo)


def test_ausencia_de_dado_nunca_parece_valor_bom():
    for p in paineis():
        if p["type"] in ("row", "alertlist"):
            continue
        assert p["fieldConfig"]["defaults"]["noValue"] == "sem dado", p["title"]
    geral = painel("Dentro da meta?")
    assert len(geral["targets"]) == len(COM_META)
    assert all(a["expr"].endswith("or on() vector(-1)") for a in geral["targets"])
    textos = geral["fieldConfig"]["defaults"]["mappings"][0]["options"]
    assert {v: t["text"] for v, t in textos.items()} == {
        "-1": "sem dado", "0": "fora", "1": "dentro"}


def test_painel_e_alerta_usam_o_mesmo_numero():
    for uid, titulo in (("lag_alto", "Lag do Flink"), ("dlq_alta", "Taxa de DLQ"),
                        ("conector_parado", "Conector do Debezium"),
                        ("carga_diaria_atrasada", "Carga diária"), ("job_fora", "Jobs no ar"),
                        ("regra_ampla_esquecida", "Regra ampla do firewall")):
        assert expressao(regras()[uid]) == painel(titulo)["targets"][0]["expr"], uid


def _metricas_conhecidas() -> set[str]:
    """Os nomes que cada componente publica de verdade.

    Os do Flink e do Redpanda foram lidos dos próprios serviços, com o `validador` rodando; os
    demais vêm do código.
    """
    from alert_relay.metricas import Metricas as Relay
    from api.metricas import Metricas as Api
    from connect.monitor_slot import Monitor

    nomes = {"up", *METRICAS}
    dados = RAIZ / "observability" / "monitor" / "tests" / "dados"
    for arquivo in dados.glob("metricas-*.txt"):
        nomes |= set(arquivo.read_text(encoding="utf-8").split())
    for registro in (Relay().registro, Api().registro, Monitor("dsn").registro):
        for familia in registro.collect():
            nomes.add(familia.name)
            sufixos = {"counter": ("_total",), "histogram": ("_bucket", "_count", "_sum")}
            nomes |= {familia.name + s for s in sufixos.get(familia.type, ())}
    return nomes


def test_toda_metrica_consultada_existe():
    conhecidas = _metricas_conhecidas()
    padrao = re.compile(r"\b(?:creditpulse|flink|redpanda|kafka|debezium)_\w+")
    for nome, expr in expressoes().items():
        sem_filtros = re.sub(r"\{[^}]*\}", "", re.sub(r"by \([^)]*\)", "", expr))
        for metrica in padrao.findall(sem_filtros):
            assert metrica in conhecidas, (nome, metrica)


def test_checkpoint_e_coletado_a_tempo_do_alerta():
    """Checkpoint, coleta e raspagem precisam caber no limite, senão há alarme falso."""
    from datetime import date

    import yaml

    from observability.monitor.coletas import montar

    fontes = {f.nome: f for f in montar("a", "b", "k", "http://r", date(2027, 1, 1))}
    prometheus = yaml.safe_load(
        (RAIZ / "observability" / "prometheus.yml").read_text(encoding="utf-8"))
    raspagem = int(prometheus["global"]["scrape_interval"].removesuffix("s"))
    assert 30 + fontes["checkpoints"].intervalo_s + raspagem < 60
