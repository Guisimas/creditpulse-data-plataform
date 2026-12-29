"""Testes de `flink/recarga.py`: critério, pré-condições e o ciclo com o Flink falso."""

from __future__ import annotations

import json
import subprocess

import pytest

from flink import operar, recarga

MB = 1024 * 1024


def _carga(n, metaspace=100 * MB, classes=10_000, pid=7, tm="tm-1", jobs=operar.ATIVOS):
    return {"carga": n, "pid": pid, "inicio_processo": "2026-12-27T00:00:00Z", "taskmanager": tm,
            "metaspace_bytes": metaspace, "classes": classes, "jobs_rodando": list(jobs)}


def _cargas(ultima=None):
    # A primeira carga é menor: a referência é a segunda.
    lista = [_carga(1, metaspace=60 * MB, classes=6_000)] + [_carga(n) for n in range(2, 7)]
    if ultima:
        lista[-1] = {**lista[-1], **ultima}
    return lista


def test_aprova_uso_estavel_ate_cinco_por_cento():
    assert recarga.avaliar(_cargas(), 5)["ok"] is True
    assert recarga.avaliar(_cargas({"metaspace_bytes": 105 * MB, "classes": 10_500}), 5)["ok"]


@pytest.mark.parametrize("ultima, motivo", [
    ({"metaspace_bytes": 105 * MB + 1}, "metaspace_bytes"),
    ({"classes": 10_501}, "classes"),
    ({"pid": 8}, "processo"),
    ({"inicio_processo": "outro"}, "processo"),
    ({"taskmanager": "tm-2"}, "processo"),
    ({"jobs_rodando": ["validador"]}, "fora de RUNNING"),
])
def test_reprova(ultima, motivo):
    resultado = recarga.avaliar(_cargas(ultima), 5)
    assert resultado["ok"] is False and motivo in " ".join(resultado["motivos"])


def test_menos_de_cinco_recargas_nunca_aprova():
    assert recarga.avaliar(_cargas()[:3], 2)["ok"] is False
    assert recarga.avaliar(_cargas()[:4], 5)["ok"] is False
    assert recarga.avaliar([], 5, "carga 1: caiu")["motivos"][0] == "carga 1: caiu"


class FlinkFalso:
    def __init__(self, jobs=operar.ATIVOS):
        self.nomes, self.leituras = list(jobs), 0

    def disponivel(self):
        return True

    def jobs(self):
        return [{"jid": n, "name": n, "state": "RUNNING"} for n in self.nomes]

    def taskmanagers(self):
        return ["tm-1"]

    def metricas_taskmanager(self, tm, nomes):
        self.leituras += 1
        # A primeira leitura de cada par é a antiga.
        valor = {"Used": 100 * MB if self.leituras % 2 == 0 else 1, "Max": 256 * MB,
                 "ClassesLoaded": 12_000, "ClassesUnloaded": 2_000}
        return {n: float(valor[n.rsplit(".", 1)[-1]]) for n in nomes}


@pytest.fixture
def sem_espera(monkeypatch):
    monkeypatch.setattr(recarga.time, "sleep", lambda s: None)
    monkeypatch.setattr(recarga, "ler_memoria",
                        lambda f, _ler=recarga.ler_memoria: _ler(f, lambda s: None))
    monkeypatch.setattr(recarga, "processo", lambda: {"pid": 7, "inicio_processo": "t0"})
    monkeypatch.setattr(recarga, "forcar_coleta", lambda: True)


def test_ciclo_completo_grava_o_relatorio(sem_espera, monkeypatch, tmp_path, capsys):
    chamadas = []
    monkeypatch.setattr(operar, "Flink", FlinkFalso)
    monkeypatch.setattr(operar, "down",
                        lambda f, sem_savepoint: chamadas.append(("down", sem_savepoint)) or 0)
    monkeypatch.setattr(operar, "up",
                        lambda j, sem_savepoint, flink: chamadas.append(("up", sem_savepoint)) or 0)
    saida = tmp_path / "m.json"
    assert recarga.main(["--saida", str(saida)]) == 0
    dados = json.loads(saida.read_text(encoding="utf-8"))
    assert chamadas == [("down", False), ("up", False)] * 5  # sempre com savepoint
    assert [c["carga"] for c in dados["cargas"]] == [1, 2, 3, 4, 5, 6]
    assert dados["cargas"][0]["metaspace_bytes"] == 100 * MB
    assert dados["cargas"][0]["classes"] == 10_000
    # Não sobrescreve uma evidência.
    assert recarga.main(["--saida", str(saida)]) == 2
    capsys.readouterr()


def test_queda_no_meio_vira_relatorio_reprovado(sem_espera, monkeypatch, tmp_path, capsys):
    voltas = iter([0, 1])
    monkeypatch.setattr(operar, "Flink", FlinkFalso)
    monkeypatch.setattr(operar, "down", lambda f, sem_savepoint: 0)
    monkeypatch.setattr(operar, "up", lambda j, sem_savepoint, flink: next(voltas))
    saida = tmp_path / "m.json"
    assert recarga.main(["--saida", str(saida)]) == 1
    dados = json.loads(saida.read_text(encoding="utf-8"))
    assert len(dados["cargas"]) == 2 and "carga 3" in dados["motivos"][0]
    capsys.readouterr()


def test_pre_condicao_nao_mexe_nos_jobs(sem_espera, monkeypatch, tmp_path):
    def proibido(*a, **k):
        raise AssertionError("não devia parar nem subir jobs")

    monkeypatch.setattr(operar, "Flink", lambda: FlinkFalso(["validador"]))
    monkeypatch.setattr(operar, "down", proibido)
    monkeypatch.setattr(operar, "up", proibido)
    assert recarga.main(["--saida", str(tmp_path / "m.json")]) == 2
    assert recarga.main(["--vezes", "0", "--saida", str(tmp_path / "m.json")]) == 2
    assert not (tmp_path / "m.json").exists()


def test_jcmd_copia_o_jdk_uma_vez_e_usa_o_dono_da_jvm(monkeypatch):
    chamadas, copiado = [], []

    def docker(*args, timeout=60):
        chamadas.append(args)
        if args[:3] == ("exec", "tm", "test") and not copiado:
            raise subprocess.CalledProcessError(1, "docker")
        if args[0] == "create":
            return "jdk"
        if args[0] == "cp" and args[2].startswith("tm:"):
            copiado.append(args[2])
        return "9999:9999" if "stat" in args else "ok"

    monkeypatch.setattr(recarga, "_docker", docker)
    monkeypatch.setattr(recarga, "conteiner_taskmanager", lambda: "tm")
    assert recarga.forcar_coleta() is True
    assert ("rm", "jdk") in chamadas  # o contêiner de origem não sobra
    assert chamadas[-1] == ("exec", "--user", "9999:9999", "tm",
                            f"{recarga.JDK_NO_CONTEINER}/bin/jcmd", "1", "GC.run")
    assert recarga.jcmd("VM.version") == "ok"
    assert len(copiado) == 1


def test_coleta_que_falha_so_avisa(monkeypatch):
    def falhar(*args):
        raise subprocess.CalledProcessError(1, "docker")

    monkeypatch.setattr(recarga, "jcmd", falhar)
    assert recarga.forcar_coleta() is False


def _coletar(monkeypatch, contagens):
    """Cada espera anda o relógio; a última contagem se repete."""
    fila, tempo = list(contagens), [0.0]
    monkeypatch.setattr(recarga, "forcar_coleta", lambda: True)
    monkeypatch.setattr(recarga, "contar_carregadores",
                        lambda: fila.pop(0) if len(fila) > 1 else fila[0])
    r = recarga.coletar(lambda s: tempo.__setitem__(0, tempo[0] + s), lambda: tempo[0])
    return r, tempo[0]


def test_toda_carga_e_medida_depois_do_mesmo_tempo(monkeypatch):
    for contagens in ([9, 8, 7], [7]):
        r, esperou = _coletar(monkeypatch, contagens)
        assert r["coleta_forcada"] and r["carregadores"][-1] == 7
        assert esperou == recarga.ESPERA_CARREGADORES_S


def test_vazamento_continua_contado_depois_do_prazo(monkeypatch):
    r, esperou = _coletar(monkeypatch, [14])
    assert r["carregadores"][-1] == 14 and esperou == recarga.ESPERA_CARREGADORES_S


def test_cada_carga_passa_do_cache_do_flink_antes_da_seguinte(monkeypatch):
    tempo, recargas = [0.0], []
    monkeypatch.setattr(recarga.time, "monotonic", lambda: tempo[0])
    monkeypatch.setattr(recarga.time, "sleep", lambda s: tempo.__setitem__(0, tempo[0] + s))
    monkeypatch.setattr(recarga, "processo", lambda: {"pid": 7, "inicio_processo": "t0"})
    monkeypatch.setattr(recarga, "medir", lambda f, n, s: tempo.__setitem__(0, tempo[0] + 30) or {
        "carga": n, "pid": 7, "inicio_processo": "t0", "taskmanager": "tm", "metaspace_bytes": 1,
        "classes": 1, "jobs_rodando": list(operar.ATIVOS)})
    monkeypatch.setattr(recarga, "recarregar", lambda f: recargas.append(tempo[0]))
    assert recarga.executar(FlinkFalso(), 5, 0)["ok"]
    assert [b - a for a, b in zip([0.0, *recargas], recargas, strict=False)] == [320.0] * 5
