"""Seis cargas dos sete jobs no mesmo TaskManager, com o Metaspace estável a partir da segunda.

Com o driver do Postgres dentro do jar, cada job com JDBC deixava as suas classes presas no
`DriverManager` da JVM, e o processo caía na terceira ou quarta carga. O arquivo fica por último na
ordem alfabética porque para e religa os jobs da pilha compartilhada pela sessão.
"""

from __future__ import annotations

import pytest

from flink import operar, recarga

pytestmark = pytest.mark.lento


def test_cinco_recargas_nao_acumulam_classes(streaming, tmp_path, monkeypatch):
    s = streaming(operar.ATIVOS)
    tm = s.taskmanager.get_wrapped_container().id
    monkeypatch.setattr(recarga, "conteiner_taskmanager", lambda: tm)
    monkeypatch.setattr(operar, "SAVEPOINTS", tmp_path / "savepoints.json")
    monkeypatch.setattr(
        operar, "up",
        lambda jobs, sem_savepoint, flink: operar.submeter(
            flink, operar.ATIVOS, lambda: s.jar(tmp_path), operar.ler_savepoints()))

    # As opções da JVM já chegaram coladas numa só, sem nenhum aviso.
    propriedades = recarga.jcmd("VM.system_properties").splitlines()
    assert {"user.timezone=UTC", "pgjdbc.config.cleanup.thread.ttl=1000"} <= set(propriedades)

    resultado = recarga.executar(s.api(), recarga.MINIMO_RECARGAS, estabilizar_s=5)

    medidas = [(c["metaspace_bytes"], c["classes"], c["coleta_forcada"],
                c["carregadores"])
               for c in resultado["cargas"]]
    assert resultado["ok"], (resultado["motivos"], medidas)
    assert all(coleta for *_, coleta, _ in medidas), "sem coleta completa, o número inclui lixo"
    # O driver registrado é um só, o do carregador do Flink. Sobra no máximo um job encerrado: a
    # thread de limpeza do driver, única na JVM, guarda o contexto do job que a criou. Um segundo já
    # seria acúmulo.
    carregadores = recarga.contar_carregadores()
    assert carregadores <= len(operar.ATIVOS) + 1, carregadores
