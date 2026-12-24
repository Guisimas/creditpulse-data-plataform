"""Testes de `infra/metricas_postgres.py` (ADR 012, decisão 17), sem chamar o Azure."""

from __future__ import annotations

import json

from infra import metricas_postgres as mp
from infra.operar import Falha


def _resposta(valores):
    return json.dumps({"value": [{"timeseries": [{"data": [
        {"timeStamp": f"2027-01-01T00:0{i}:00Z", "average": v} for i, v in enumerate(valores)]}]}]})


def test_serie_ignora_minutos_vazios_e_resumo():
    pontos = mp.serie(json.loads(_resposta([10.0, None, 30.0, 100.0])))
    assert [v for _, v in pontos] == [10.0, 30.0, 100.0]
    assert mp.resumo(pontos) == {"minutos": 3, "media": 46.67, "p95": 100.0, "min": 10.0,
                                 "max": 100.0}
    assert mp.resumo([]) == {"minutos": 0}


def test_metrica_que_falha_nao_derruba_as_outras():
    chamadas = []

    def chamar(*args):
        metrica = args[args.index("--metric") + 1]
        chamadas.append(args)
        if metrica == "cpu_credits_remaining":
            raise Falha("az monitor terminou com 1")
        return _resposta([50.0, 70.0])

    saida = mp.coletar("/sub/x/servers/psql", "2027-01-01T00:00:00+00:00",
                       "2027-01-01T02:00:00+00:00", "sub",
                       metricas=("cpu_percent", "cpu_credits_remaining"), chamar=chamar)
    assert saida["cpu_percent"]["media"] == 60.0
    assert saida["cpu_credits_remaining"] == {"erro": "Falha"}
    assert "--interval" in chamadas[0] and "PT1M" in chamadas[0]


def test_janela_vem_do_relatorio_da_latencia(tmp_path):
    arquivo = tmp_path / "latencia-e2e.json"
    arquivo.write_text(json.dumps({"inicio": "2027-01-01T01:25:26+00:00",
                                   "fim": "2027-01-01T03:25:30+00:00", "ok": False}))
    assert mp.ler_janela(arquivo) == ("2027-01-01T01:25:26+00:00", "2027-01-01T03:25:30+00:00")


def test_sem_janela_e_precondicao(tmp_path):
    assert mp.main(["--saida", str(tmp_path / "x.json")]) == 2
