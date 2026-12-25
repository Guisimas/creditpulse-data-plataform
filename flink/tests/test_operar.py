"""Testes de `flink/operar.py` com a REST do Flink falsa."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from flink import operar


class FlinkFalso(operar.Flink):
    """Guarda as chamadas; cada job submetido fica RUNNING, salvo os listados em `falham`."""

    def __init__(self, rodando: dict[str, str] | None = None, falham: tuple[str, ...] = ()):
        super().__init__("http://falso")
        self.submetidos: list[tuple[str, dict]] = []
        self.jars: list[Path] = []
        self.falham = falham
        self.estado = {nome: ("RUNNING", jid) for nome, jid in (rodando or {}).items()}
        self.cancelados: list[str] = []

    def disponivel(self) -> bool:
        return True

    def jobs(self):
        return [{"jid": jid, "name": nome, "state": est}
                for nome, (est, jid) in self.estado.items()]

    def enviar_jar(self, caminho: Path) -> str:
        self.jars.append(caminho)
        return "jar-1"

    def rodar(self, jar_id: str, corpo: dict) -> str:
        nome = corpo["programArgsList"][1] if corpo["programArgsList"] else (
            corpo["entryClass"].split(".")[-1].removeprefix("Job").lower())
        jid = f"id-{nome}"
        self.submetidos.append((nome, corpo))
        self.estado[nome] = ("FAILED" if nome in self.falham else "RUNNING", jid)
        return jid

    def detalhe(self, jid: str) -> dict:
        for est, j in self.estado.values():
            if j == jid:
                return {"state": est, "vertices": [{"status": est}]}
        return {}

    def causa_raiz(self, jid: str) -> str:
        bruto = ("org.postgresql.util.PSQLException: FATAL: password authentication failed\n"
                 "\tat x.y\nCaused by: java.io.IOException: password=s3nh4-real host "
                 "pg-creditpulse.postgres.database.azure.com client_secret=sp-segredo-123 "
                 "conta.dfs.core.windows.net")
        return operar.higienizar_causa(bruto, {"PG_FLINK_SENHA": "s3nh4-real"})

    def cancelar(self, jid: str) -> None:
        self.cancelados.append(jid)
        for nome, (_, j) in list(self.estado.items()):
            if j == jid:
                self.estado[nome] = ("CANCELED", j)

    def pendentes(self, jid: str) -> int | None:
        return 0

    def parar_com_savepoint(self, jid: str, timeout_s: float = 180) -> str:
        self.cancelar(jid)
        return f"file:///opt/flink/checkpoints/savepoints/sp-{jid}"


def _jar(tmp_path: Path):
    arquivo = tmp_path / "creditpulse-flink.jar"
    arquivo.write_bytes(b"PK")
    return lambda: arquivo


def _eventos(capsys) -> list[dict]:
    linhas = capsys.readouterr().err.splitlines()
    return [json.loads(linha) for linha in linhas if linha.startswith("{")]


def test_jobs_ativos_na_ordem_de_subida():
    assert operar.ordenar(operar.ATIVOS) == list(operar.ATIVOS)
    assert operar.ATIVOS[:2] == ("validador", "posicao")
    assert "espelho" in operar.ATIVOS
    assert operar.ATIVOS[-1] == "arquivamento"
    assert "teste_dominio" not in operar.ATIVOS


def test_ordem_de_subida_do_contrato():
    assert operar.ORDEM[:2] == ("validador", "posicao")
    assert operar.ordenar(["espelho", "posicao", "validador", "carteira"]) == [
        "validador", "posicao", "carteira", "espelho"]
    with pytest.raises(operar.PreCondicao):
        operar.ordenar(["nao_existe"])


def test_submete_na_ordem_e_registra_eventos(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(operar, "ATIVOS", ("validador", "posicao", "carteira"))
    flink = FlinkFalso()
    codigo = operar.submeter(flink, ["carteira", "validador", "posicao"], _jar(tmp_path), {},
                             esperar=operar.esperar_rodando)
    assert codigo == 0
    assert [n for n, _ in flink.submetidos] == ["validador", "posicao", "carteira"]
    assert len(flink.jars) == 1
    eventos = [e["evento"] for e in _eventos(capsys)]
    assert eventos.count("job_submetido") == 3
    assert eventos[-1] == "jobs_prontos"


def test_nao_resubmete_job_ja_rodando(tmp_path):
    flink = FlinkFalso(rodando={"validador": "id-velho"})
    assert operar.submeter(flink, ["validador"], _jar(tmp_path), {}) == 0
    assert flink.submetidos == []
    assert flink.jars == []


def test_argumentos_de_submissao_sem_segredo(monkeypatch):
    segredos = {"PG_FLINK_SENHA": "s3nh4", "FLINK_SP_CLIENT_SECRET": "sp-segredo",
                "PG_HOST": "pg.exemplo"}
    for k, v in segredos.items():
        monkeypatch.setenv(k, v)
    for job in operar.CATALOGO.values():
        corpo = json.dumps(operar.corpo_submissao(job, "file:///sp/1"))
        assert not any(v in corpo for v in segredos.values())
    sql = operar.corpo_submissao(operar.CATALOGO["velocity"])
    assert sql == {"entryClass": "br.creditpulse.flink.sql.ExecutorSql",
                   "programArgsList": ["--job", "velocity"], "parallelism": 1}
    retomado = operar.corpo_submissao(operar.CATALOGO["validador"], "file:///sp/1")
    assert retomado["savepointPath"] == "file:///sp/1"


def test_retoma_do_savepoint_da_sessao(tmp_path, capsys):
    flink = FlinkFalso()
    operar.submeter(flink, ["validador"], _jar(tmp_path), {"validador": "file:///sp/v"})
    assert flink.submetidos[0][1]["savepointPath"] == "file:///sp/v"
    assert "job_retomado" in [e["evento"] for e in _eventos(capsys)]


def test_job_que_falha_para_a_subida_com_causa_higienizada(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(operar.time, "sleep", lambda _s: None)
    flink = FlinkFalso(falham=("validador",))
    codigo = operar.submeter(flink, ["validador", "posicao"], _jar(tmp_path), {})
    assert codigo == 1
    assert [n for n, _ in flink.submetidos] == ["validador"]
    falha = next(e for e in _eventos(capsys) if e["evento"] == "job_falhou")
    texto = json.dumps(falha)
    assert falha["job"] == "validador"
    for vazado in ("s3nh4-real", "pg-creditpulse.postgres.database.azure.com", "sp-segredo-123",
                   "conta.dfs.core.windows.net", "\tat x.y"):
        assert vazado not in texto
    assert "PSQLException" in texto


def test_pre_condicao_sem_variaveis_sai_com_2(monkeypatch, capsys):
    for v in operar.VARIAVEIS + ("ARQUIVO_URI",):
        monkeypatch.delenv(v, raising=False)
    assert operar.main(["up"]) == 2
    erro = next(e for e in _eventos(capsys) if e["evento"] == "pre_condicao")
    assert "PG_FLINK_SENHA" in erro["mensagem"]


def test_pre_condicao_conector_parado_sai_com_2(monkeypatch, capsys):
    for v in operar.VARIAVEIS:
        monkeypatch.setenv(v, "x")

    def conector():
        raise operar.PreCondicao("conector creditpulse-cdc não está RUNNING: rode `make cdc-up`")

    monkeypatch.setattr(operar, "conferir_conector", conector)
    assert operar.main(["up"]) == 2


def test_arquivo_local_dispensa_adls_e_service_principal():
    operar.conferir_variaveis({"PG_FLINK_SENHA": "x", "ARQUIVO_URI": "file:///tmp/arquivo"})
    with pytest.raises(operar.PreCondicao):
        operar.conferir_variaveis({"ARQUIVO_URI": "file:///tmp/arquivo"})


def test_teste_dominio_so_sobe_quando_ativo(tmp_path):
    regras = tmp_path / "regras.toml"
    regras.write_text("[teste_dominio]\nativo = false\n", encoding="utf-8")
    assert "teste_dominio" not in operar.jobs_padrao(regras)
    regras.write_text("[teste_dominio]\nativo = true\n", encoding="utf-8")
    assert operar.jobs_padrao(regras)[-1] == "teste_dominio"


def test_down_com_savepoint_guarda_e_sem_savepoint_descarta(tmp_path, monkeypatch):
    monkeypatch.setattr(operar, "SAVEPOINTS", tmp_path / "savepoints.json")
    flink = FlinkFalso(rodando={"validador": "id-v", "posicao": "id-p"})
    assert operar.down(flink, sem_savepoint=False) == 0
    # Para na ordem inversa da subida.
    assert flink.cancelados == ["id-p", "id-v"]
    guardados = operar.ler_savepoints()
    assert guardados == {"validador": "file:///opt/flink/checkpoints/savepoints/sp-id-v",
                         "posicao": "file:///opt/flink/checkpoints/savepoints/sp-id-p"}

    flink = FlinkFalso(rodando={"validador": "id-v2"})
    assert operar.down(flink, sem_savepoint=True, tolerante=True) == 0
    assert operar.ler_savepoints() == {}
    assert not (tmp_path / "savepoints.json").exists()


def test_down_tolerante_sem_jobmanager(monkeypatch, tmp_path):
    monkeypatch.setattr(operar, "SAVEPOINTS", tmp_path / "savepoints.json")
    (tmp_path / "savepoints.json").write_text("{\"validador\": \"x\"}", encoding="utf-8")
    flink = FlinkFalso()
    monkeypatch.setattr(flink, "disponivel", lambda: False)
    assert operar.down(flink, sem_savepoint=True, tolerante=True) == 0
    assert operar.ler_savepoints() == {}


def test_status_mostra_causa_higienizada_do_job_que_falhou(monkeypatch, capsys):
    flink = FlinkFalso(rodando={"validador": "id-validador"})
    flink.estado["posicao"] = ("FAILED", "id-posicao")
    monkeypatch.setattr(flink, "ultimo_checkpoint", lambda jid: {"id": 7}, raising=False)
    monkeypatch.setattr(operar, "atraso_por_grupo", lambda grupos: {})
    monkeypatch.setattr(operar, "mensagens_dlq", lambda: {})
    assert operar.status(flink, como_json=True) == 1
    saida = json.loads(capsys.readouterr().out)
    jobs = {j["job"]: j for j in saida["jobs"]}
    assert jobs["validador"]["estado"] == "RUNNING"
    assert "causa" not in jobs["validador"]
    assert jobs["posicao"]["estado"] == "FAILED"
    assert "password authentication failed" in jobs["posicao"]["causa"]
    assert "s3nh4-real" not in jobs["posicao"]["causa"]
    assert "sp-segredo-123" not in jobs["posicao"]["causa"]
    assert jobs["carteira"]["estado"] == "AUSENTE"
    assert jobs["validador"]["pendentes_fonte"] == 0
    assert jobs["posicao"]["pendentes_fonte"] is None


def test_erro_da_rest_mostra_a_causa_raiz_mesmo_com_trace_longo():
    trace = ("org.apache.flink.runtime.rest.handler.RestHandlerException: Could not execute "
             "application.\n" + "\tat a.b.C(D.java:1)\n" * 200
             + "Caused by: java.lang.IllegalStateException: causa verdadeira\n\tat x.y\n")
    corpo = json.dumps({"errors": [trace]})
    resumo = operar.higienizar_causa(operar.texto_do_erro(corpo))
    assert "causa verdadeira" in resumo[:1500]
    assert operar.texto_do_erro("não é json") == "não é json"


class _FlinkComFonteLimitada:
    """Job RUNNING com uma fonte já FINISHED, como o `VALUES` do `concentracao`."""

    def __init__(self, vertices: list[str]):
        self.vertices = vertices

    def detalhe(self, jid: str) -> dict:
        return {"state": "RUNNING", "vertices": [{"status": s} for s in self.vertices]}


def test_esperar_rodando_aceita_fonte_limitada_ja_terminada():
    operar.esperar_rodando(_FlinkComFonteLimitada(["RUNNING", "FINISHED", "RUNNING"]), "id", 1)


def test_esperar_rodando_nao_aceita_operador_ainda_subindo(monkeypatch):
    monkeypatch.setattr(operar.time, "sleep", lambda _s: None)
    with pytest.raises(operar.ErroFlink, match="não chegou a RUNNING"):
        operar.esperar_rodando(_FlinkComFonteLimitada(["RUNNING", "INITIALIZING"]), "id", 0.05)


class _FlinkComMetricas(operar.Flink):
    """REST falsa com duas fontes Kafka e um operador que não é fonte."""

    def _pedir(self, metodo, caminho, corpo=None, dados=None, tipo="application/json"):
        if caminho == "/jobs/j1":
            return {"vertices": [{"id": "a", "name": "Source: posicao[1] -> Calc"},
                                 {"id": "b", "name": "Source: proposta[26]"},
                                 {"id": "c", "name": "Join[35] -> Sink"}]}
        if caminho.endswith("/metrics"):
            assert "/vertices/c/" not in caminho
            return [{"id": "0.Source__x.pendingRecords"}, {"id": "0.Source__x.watermarkLag"}]
        if "/vertices/a/" in caminho:
            return [{"id": "0.Source__x.pendingRecords", "value": "554"}]
        return [{"id": "0.Source__x.pendingRecords", "value": "NaN"}]


def test_pendentes_soma_o_pending_records_das_fontes():
    assert _FlinkComMetricas().pendentes("j1") == 554


def test_atraso_da_particao_nao_conta_marcadores_de_transacao():
    # Resíduo pequeno sem registro legível: só marcadores de commit (ADR 012, decisão 19).
    assert operar.atraso_da_particao(550, 552, lambda: False) == 0
    # Com um registro legível, o resíduo é atraso real.
    assert operar.atraso_da_particao(550, 552, lambda: True) == 2
    # Sem resíduo, nada a ler.
    lidos = []
    assert operar.atraso_da_particao(552, 552, lambda: lidos.append(1) or True) == 0
    assert lidos == []
    # Acima do resíduo de marcadores, o atraso é real sem ler a partição.
    alto = 100 + operar.RESIDUO_MARCADORES + 1
    assert operar.atraso_da_particao(100, alto, lambda: lidos.append(1) or False) == alto - 100
    assert lidos == []
