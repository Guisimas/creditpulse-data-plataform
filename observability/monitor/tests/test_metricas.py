"""Publicação das métricas do monitor: ausência de dado, isolamento entre fontes e /health."""

from __future__ import annotations

import threading
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta

import pytest

from flink import operar, sessao
from observability.monitor import coletas
from observability.monitor.metricas import METRICAS, Amostra, Fonte, Painel, servidor


class Relogio:
    def __init__(self):
        self.agora = 1000.0

    def __call__(self):
        return self.agora


def _series(painel: Painel) -> dict[str, float]:
    return {linha.rsplit(" ", 1)[0]: float(linha.rsplit(" ", 1)[1])
            for linha in painel.texto().decode().splitlines() if not linha.startswith("#")}


def _falha():
    raise ConnectionError("host=segredo.postgres.database.azure.com user=fulano")


def test_sem_amostra_nao_ha_serie_e_a_coleta_aparece():
    painel = Painel([Fonte("latencia", lambda: [])])
    assert _series(painel) == {'creditpulse_saude_coleta_ok{fonte="latencia"}': 0.0}
    assert painel.coletar(painel.fontes[0])
    assert _series(painel) == {'creditpulse_saude_coleta_ok{fonte="latencia"}': 1.0}


def test_a_falha_de_uma_fonte_apaga_so_as_series_dela():
    estado = {"ok": True}
    a = Fonte("a", lambda: [Amostra("creditpulse_conector_ativo", 1)] if estado["ok"]
              else _falha())
    b = Fonte("b", lambda: [Amostra("creditpulse_replay_em_andamento", 0)])
    painel = Painel([a, b])
    for fonte in painel.fontes:
        painel.coletar(fonte)
    assert _series(painel)["creditpulse_conector_ativo"] == 1
    estado["ok"] = False
    assert not painel.coletar(a)
    series = _series(painel)
    assert "creditpulse_conector_ativo" not in series
    assert series["creditpulse_replay_em_andamento"] == 0
    assert series['creditpulse_saude_coleta_ok{fonte="a"}'] == 0
    assert series['creditpulse_saude_coleta_ok{fonte="b"}'] == 1


def test_uma_fonte_travada_vence_em_vez_de_repetir_o_numero_velho():
    relogio = Relogio()
    fonte = Fonte("a", lambda: [Amostra("creditpulse_conector_ativo", 1)], intervalo_s=15)
    painel = Painel([fonte], relogio)
    painel.coletar(fonte)
    relogio.agora += 60
    assert _series(painel)["creditpulse_conector_ativo"] == 1
    relogio.agora += 1
    assert _series(painel) == {'creditpulse_saude_coleta_ok{fonte="a"}': 0.0}


def test_a_falha_nao_leva_host_nem_usuario_ao_log(capsys):
    painel = Painel([Fonte("a", _falha)])
    painel.coletar(painel.fontes[0])
    painel.coletar(painel.fontes[0])
    log = capsys.readouterr().err
    assert log.count("coleta_falhou") == 1, "só na mudança de estado"
    assert "ConnectionError" in log
    assert "segredo" not in log and "fulano" not in log


def test_health_responde_200_com_o_banco_fora_e_503_com_o_laco_parado():
    relogio = Relogio()
    painel = Painel([Fonte("serving", _falha)], relogio)
    http = servidor(painel, 0)
    threading.Thread(target=http.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{http.server_address[1]}/health"
    try:
        relogio.agora += 50
        painel.coletar(painel.fontes[0])
        relogio.agora += 50
        with urllib.request.urlopen(url, timeout=5) as resposta:
            assert resposta.status == 200
        relogio.agora += 11
        with pytest.raises(urllib.error.HTTPError) as erro:
            urllib.request.urlopen(url, timeout=5)
        assert erro.value.code == 503
    finally:
        http.shutdown()
        http.server_close()


def test_rotulos_so_com_valores_fechados():
    permitidos = {"quantil", "tabela", "grupo", "job_name", "status", "fonte"}
    assert {r for rotulos, _ in METRICAS.values() for r in rotulos} <= permitidos
    with pytest.raises(KeyError):
        Amostra("creditpulse_inventada", 1)
    with pytest.raises(ValueError):
        Amostra("creditpulse_conector_ativo", 1, ("123.456.789-09",))


# ------------------------------------------------------------------ fontes sem banco


@pytest.fixture
def estado(tmp_path, monkeypatch):
    monkeypatch.setenv("MONITOR_ESTADO", str(tmp_path))
    monkeypatch.setattr(sessao, "id_atual", lambda: "cluster-a")


def _reconciliacao(sessao_id: str) -> None:
    sessao.gravar_estado("reconciliacao", {
        "momento": "2026-12-28T10:00:00+00:00", "sessao": sessao_id, "perdidos": 0,
        "duplicados": 2, "ok": False})


def test_reconciliacao_de_outra_sessao_vale_como_sem_dado(estado):
    assert coletas.ler_reconciliacao() == []
    _reconciliacao("cluster-antigo")
    assert coletas.ler_reconciliacao() == []
    _reconciliacao("cluster-a")
    valores = {a.metrica: a.valor for a in coletas.ler_reconciliacao()}
    assert valores == {
        "creditpulse_reconciliacao_em": datetime(2026, 12, 28, 10, tzinfo=UTC).timestamp(),
        "creditpulse_reconciliacao_perdidos": 0, "creditpulse_reconciliacao_duplicados": 2}


def test_replay_so_conta_enquanto_roda(estado):
    assert coletas.ler_replay()[0].valor == 0
    sessao.gravar_estado("replay", {"em_andamento": True})
    assert coletas.ler_replay()[0].valor == 1


def test_regra_ampla_esquecida_aberta_pelo_arquivo_do_orquestrador(estado, tmp_path):
    from analitico.orquestrar import gravar_estado

    agora = datetime(2026, 12, 30, 9, 0, tzinfo=UTC)
    assert coletas.ler_firewall(agora)[0].valor == 0  # sem o arquivo
    arquivo = tmp_path / "firewall.json"
    # Exclusão que falhou alerta na hora: a regra pode estar aberta para a internet inteira.
    for minutos, status, valor in ((30, "aberta", 0), (70, "aberta", 0), (71, "aberta", 1),
                                   (300, "fechada", 0), (1, "falha_ao_fechar", 1)):
        gravar_estado(arquivo, {"regra": "databricks-carga-202612300800", "status": status,
                                "aberta_em": (agora - timedelta(minutes=minutos)).isoformat(),
                                "fechada_em": None})
        assert coletas.ler_firewall(agora)[0].valor == valor, (minutos, status)


@pytest.mark.parametrize(("resposta", "ativo"), [
    ({"conector": "RUNNING", "tarefas": ["RUNNING"]}, 1),
    ({"conector": "RUNNING", "tarefas": ["FAILED"]}, 0),
    ({"conector": "RUNNING", "tarefas": []}, 0),
    ({"conector": "STOPPED", "tarefas": []}, 0),
    (None, 0),
])
def test_conector_ativo_exige_a_tarefa(resposta, ativo):
    class Api:
        def estado(self):
            return resposta and {"motivo": None, **resposta}

        def reiniciar_falhas(self):
            pass

    assert coletas.Conector(Api())()[0] == Amostra("creditpulse_conector_ativo", ativo)


class ApiComFalha:
    def __init__(self, motivo="Couldn't obtain encoding for database oltp"):
        self.motivo, self.tarefa, self.pedidos, self.recusa = motivo, "FAILED", 0, False

    def estado(self):
        return {"conector": "RUNNING", "tarefas": [self.tarefa],
                "motivo": self.motivo if self.tarefa == "FAILED" else None}

    def reiniciar_falhas(self):
        self.pedidos += 1
        if self.recusa:
            raise RuntimeError("409: rebalance in process")


def _instantes_dos_reinicios(conector, api, relogio, duracao_s):
    instantes, inicio = [], relogio.agora
    while relogio.agora < inicio + duracao_s:
        antes = api.pedidos
        conector()
        if api.pedidos > antes:
            instantes.append(relogio.agora - inicio)
        relogio.agora += 5
    return instantes


def test_tarefa_em_falha_e_religada_com_espera_crescente():
    api, relogio = ApiComFalha(), Relogio()
    conector = coletas.Conector(api, relogio)
    assert _instantes_dos_reinicios(conector, api, relogio, 600) == [
        0, 10, 30, 70, 150, 270, 390, 510]
    assert conector()[1] == Amostra("creditpulse_conector_reinicios_total", api.pedidos)


def test_espera_so_volta_ao_inicio_depois_de_uma_volta_que_dura():
    api, relogio = ApiComFalha(), Relogio()
    conector = coletas.Conector(api, relogio)
    _instantes_dos_reinicios(conector, api, relogio, 100)
    api.tarefa = "RUNNING"
    _instantes_dos_reinicios(conector, api, relogio, 20)
    api.tarefa = "FAILED"
    assert _instantes_dos_reinicios(conector, api, relogio, 20) == [], "ainda espera"
    api.tarefa = "RUNNING"
    _instantes_dos_reinicios(conector, api, relogio, 300)
    api.tarefa = "FAILED"
    assert _instantes_dos_reinicios(conector, api, relogio, 15) == [0, 10]


@pytest.mark.parametrize("motivo", [
    "Schema being registered is incompatible with an earlier schema; error code: 409",
    "Register operation timed out; error code: 42201",
])
def test_schema_incompativel_nunca_e_religado(motivo):
    api, relogio = ApiComFalha(motivo), Relogio()
    assert _instantes_dos_reinicios(coletas.Conector(api, relogio), api, relogio, 300) == []


def test_reinicio_recusado_nao_esconde_o_estado_do_conector():
    api = ApiComFalha()
    api.recusa = True
    assert coletas.Conector(api, Relogio())() == [
        Amostra("creditpulse_conector_ativo", 0),
        Amostra("creditpulse_conector_reinicios_total", 0)]


def test_lag_por_grupo_sem_serie_para_quem_nao_respondeu():
    pedidos = []

    def atraso(grupos, fim):
        pedidos.extend(grupos)
        return {"flink-validador": 7, "flink-posicao": None}

    assert coletas.Lag(atraso)() == [
        Amostra("creditpulse_flink_lag_mensagens", 7, ("flink-validador",))]
    assert pedidos == [f"flink-{j}" for j in operar.ATIVOS]
    with pytest.raises(RuntimeError):
        coletas.Lag(lambda *_: {"flink-validador": None})()


def _lag_ao_vivo(confirmado, ate_s=600):
    """Lag a cada 15 s, com 40 mensagens por segundo e o offset confirmado dado por `confirmado`."""
    agora = 0

    def atraso(grupos, fim):
        return {"flink-posicao": max(fim("t", 0, 40 * agora) - confirmado(agora), 0)}

    coleta, medidas = coletas.Lag(atraso, relogio=lambda: agora), []
    for agora in range(0, ate_s + 1, 15):  # noqa: B007
        medidas.append(coleta()[0].valor)
    return medidas


def test_o_trafego_entre_dois_checkpoints_nao_conta_como_lag():
    # Checkpoint a cada 30 s que leva 10 s: sem o desconto, o lag oscilaria até 1.600.
    assert max(_lag_ao_vivo(lambda s: 40 * max((s - 10) // 30 * 30, 0))) == 0


def test_job_que_parou_de_avancar_aparece_no_lag():
    medidas = _lag_ao_vivo(lambda s: 40 * min(s, 120))
    assert medidas[8] == 0
    assert medidas[-1] == 40 * (600 - 60 - 120)
    assert medidas[12:] == sorted(medidas[12:]), "só cresce enquanto o job não volta"


def test_checkpoint_sem_nenhum_concluido_conta_do_inicio_do_job():
    class Flink:
        def jobs(self):
            return [{"name": "validador", "jid": "a", "state": "RUNNING", "start-time": 5000},
                    {"name": "posicao", "jid": "b", "state": "RESTARTING", "start-time": 5000},
                    {"name": "teste_dominio", "jid": "c", "state": "RUNNING", "start-time": 1}]

        def ultimo_checkpoint(self, jid):
            return {"a": {"fim_ms": 9000}}.get(jid)

    assert coletas.ler_checkpoints(Flink()) == [
        Amostra("creditpulse_flink_checkpoint_em", 9.0, ("validador",)),
        Amostra("creditpulse_flink_checkpoint_em", 5.0, ("posicao",))]


class ConexaoFalsa:
    def __init__(self):
        self.linhas = 0

    def execute(self, *_):
        self.linhas += 1

    def close(self):
        pass


class LeitorFalso:
    """Devolve cada sonda 200 ms depois de gravada, sem Kafka."""

    erro = None

    def __init__(self, medicao, *_):
        self.medicao, self.pronto = medicao, threading.Event()

    def start(self):
        self.pronto.set()

    def is_alive(self):
        return True

    def responder(self):
        for marca, t0 in self.medicao.enviadas.items():
            self.medicao.recebidas.setdefault(marca, t0 + 0.2)


def test_sonda_so_publica_o_que_chegou_e_esquece_o_que_saiu_da_janela():
    conn = ConexaoFalsa()
    captura = coletas.LatenciaDaCaptura("dsn", "k", "r", conexao=lambda _: conn,
                                        leitor=LeitorFalso)
    assert captura() == [], "nenhuma sonda chegou ainda"
    captura._leitor.responder()
    valores = {a.rotulos[0]: a.valor for a in captura()}
    assert conn.linhas == 2
    assert valores["0.95"] == pytest.approx(0.2)
    for marcas in (captura.medicao.enviadas, captura.medicao.recebidas):
        for marca in marcas:
            marcas[marca] -= coletas.JANELA_S + 1
    assert captura() == [], "captura parada: sem série, nunca zero"
