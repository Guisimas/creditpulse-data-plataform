"""Testes de `flink/memoria.py`: leitura do `docker stats`, picos e critério de memória."""

from __future__ import annotations

import json

import pytest

from flink import memoria


def _linha(nome: str, uso: str, limite: str) -> str:
    return json.dumps({"Name": nome, "MemUsage": f"{uso} / {limite}", "CPUPerc": "1.00%"})


def test_unidades_do_docker_stats_em_mib():
    assert memoria.mib("512MiB") == 512
    assert memoria.mib("1.5GiB") == 1536
    assert memoria.mib("1024KiB") == 1
    assert memoria.mib("0B") == 0
    with pytest.raises(ValueError):
        memoria.mib("muito")


def test_pico_por_conteiner_e_da_soma_na_mesma_amostra():
    amostras = iter([
        memoria.ler_amostra([_linha("jobmanager", "800MiB", "1.125GiB"),
                             _linha("taskmanager", "1GiB", "2.625GiB")]),
        memoria.ler_amostra([_linha("jobmanager", "500MiB", "1.125GiB"),
                             _linha("taskmanager", "2GiB", "2.625GiB"), ""]),
    ])
    relogio = iter([0.0, 0.0, 20.0])
    pico = memoria.medir(20 / 60, 10, amostrar=lambda: next(amostras), dormir=lambda _: None,
                         relogio=lambda: next(relogio))
    rel = pico.relatorio(20 / 60)
    assert rel["amostras"] == 2
    assert rel["pico_por_conteiner_mib"] == {"jobmanager": 800.0, "taskmanager": 2048.0}
    # Soma de cada amostra: 1824 e 2548; o pico da soma não é a soma dos picos (2848).
    assert rel["pico_soma_mib"] == 2548.0
    assert rel["soma_limites_mib"] == 1152.0 + 2688.0
    assert rel["ok"] is True


def test_limites_acima_de_8_gib_reprovam():
    pico = memoria.Pico()
    pico.registrar({"a": (100.0, 5000.0), "b": (100.0, 4000.0)})
    assert pico.relatorio(1)["ok"] is False


def test_sem_amostras_nao_passa():
    assert memoria.Pico().relatorio(1)["ok"] is False
