"""Testes de `flink/metricas.py` (ADR 012, decisão 17): leitura do Flink, taxas e relatório."""

from __future__ import annotations

from datetime import UTC, datetime

from flink import metricas


class FlinkFalso:
    """Um job com dois vértices; o segundo tem os contadores do sink do serving."""

    def __init__(self) -> None:
        self.linhas = 0.0
        self.listagens = 0

    def jobs(self):
        return [{"jid": "j1", "name": "posicao", "state": "RUNNING"},
                {"jid": "j0", "name": "posicao", "state": "FINISHED"}]

    def detalhe(self, jid):
        assert jid == "j1"
        return {"vertices": [{"id": "v1", "name": "tiques"},
                             {"id": "v2", "name": "estado -> serving"}]}

    def metricas_subtarefas(self, jid, vid, nomes=None, agregacao="max"):
        if nomes is None:
            self.listagens += 1
            ids = ["numRecordsIn"]
            if vid == "v2":
                ids += [f"serving_posicao_contrato.{c}" for c in metricas.CONTADORES_SINK]
            return dict.fromkeys(ids, 0.0)
        nomes = list(nomes)
        if agregacao == "max":
            return {metricas.OCUPADO: 900.0 if vid == "v2" else 10.0,
                    metricas.CONTRAPRESSAO: 800.0 if vid == "v1" else 0.0}
        assert agregacao == "sum"
        self.linhas += 1000
        valores = {"servingLinhas": self.linhas, "servingLotes": self.linhas / 500,
                   "servingMsGravando": self.linhas / 2}
        return {n: valores[n.rsplit(".", 1)[-1]] for n in nomes}


def test_le_ocupacao_contrapressao_e_contadores_do_sink():
    f = FlinkFalso()
    cache, sinks = {}, {}
    vertices, sink = metricas.ler_flink(f, cache, sinks)
    assert vertices == {"posicao": {
        "tiques": {"ocupado": 10.0, "contrapressao": 800.0},
        "estado -> serving": {"ocupado": 900.0, "contrapressao": 0.0}}}
    assert sink == {"servingLinhas": 1000.0, "servingLotes": 2.0, "servingMsGravando": 500.0}
    metricas.ler_flink(f, cache, sinks)
    assert f.listagens == 2  # a lista de métricas de cada vértice é lida uma vez só


def test_taxas_ignoram_contador_que_volta_depois_de_reinicio():
    amostras = [{"t": 0, "v": 0.0}, {"t": 10, "v": 100.0}, {"t": 20, "v": 5.0},
                {"t": 30, "v": 205.0}]
    assert metricas._taxas(amostras, lambda a: a["v"]) == [10.0, 20.0]


def test_coleta_segue_quando_uma_fonte_falha_e_relatorio_resume():
    f = FlinkFalso()
    cache, sinks = {}, {}
    instantes = iter([0.0, 15.0, 30.0])
    relogio = iter([0.0, 0.0, 15.0, 30.0])
    contadores = iter([(10, 100), (13, 3100), (16, 6100)])

    def pg():
        commits, linhas = next(contadores)
        return {"banco": "serving", "commits": float(commits), "linhas": float(linhas),
                "esperas": {"CPU": 2, "IO": 1}}

    def oltp():
        raise OSError("caiu")

    c = metricas.coletar(30, 15, lambda: metricas.ler_flink(f, cache, sinks),
                         {"serving": pg, "oltp": oltp}, dormir=lambda _: None,
                         relogio=lambda: next(relogio), agora=lambda: next(instantes))
    assert len(c.amostras) == 3
    assert c.erros == {"postgres_oltp": 3}
    dia = datetime(2027, 1, 1, tzinfo=UTC)
    r = metricas.relatorio(c, dia, dia, 15)
    assert r["amostras_flink"] == 3
    assert r["postgres"]["serving"]["linhas_por_s"]["p50"] == 200.0
    assert r["postgres"]["serving"]["commits_por_s"]["max"] == 0.2
    assert r["postgres"]["serving"]["sessoes_ativas_por_espera"] == {"CPU": 6, "IO": 3}
    s = r["sink_serving"]
    assert s["linhas"] == 2000.0 and s["lotes"] == 4.0
    assert s["ms_por_lote"] == 250.0
    assert s["linhas_por_s_gravando"] == 2000.0
    assert s["fracao_do_tempo_gravando"] == round(1.0 / 30, 3)
    assert r["flink"]["posicao"]["tiques"]["contrapressao_ms_s"]["p95"] == 800.0


def test_cliente_rest_pede_as_metricas_agregadas_do_vertice():
    from flink.operar import Flink

    pedidos = []

    class Cliente(Flink):
        def _pedir(self, metodo, caminho, corpo=None, dados=None, tipo="application/json"):
            pedidos.append(caminho)
            if "?get=" in caminho:
                return [{"id": metricas.OCUPADO, "max": 512.0}, {"id": "outra", "max": None}]
            return [{"id": "a"}, {"id": "b"}]

    c = Cliente("http://flink")
    assert c.metricas_subtarefas("j", "v", [metricas.OCUPADO, "outra"]) == {metricas.OCUPADO: 512.0}
    assert pedidos[-1] == ("/jobs/j/vertices/v/subtasks/metrics"
                           f"?get={metricas.OCUPADO},outra&agg=max")
    assert c.metricas_subtarefas("j", "v") == {"a": 0.0, "b": 0.0}
    assert c.metricas_subtarefas("j", "v", []) == {}
