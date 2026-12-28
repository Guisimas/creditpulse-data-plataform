"""O comando de replay sem contêiner: escolha do ponto, recusas, passos e interrupções."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from flink import replay as r
from flink import sessao

T0 = datetime(2026, 12, 28, 10, 0, tzinfo=UTC)
SESSAO = "cluster-1"
SAVEPOINTS = {j: f"file:///sp/{j}" for j in r.JOBS}


class AmbienteFalso:
    """Registra cada mudança, na ordem; `falhar_em` derruba a operação com esse nome."""

    def __init__(self):
        self.passos: list[str] = []
        self.falhar_em: str | None = None
        self.hora = T0 + timedelta(hours=2)
        self.id_sessao = SESSAO
        self.simulador = False
        self.relay = True
        self.no_ar = set(r.JOBS)
        self.abertos = [0]
        self.primeiro = 0
        self.envio = [{"alerta_id": "a1", "status_envio": "enviado"}]
        self.restaurado = None

    def _mudar(self, nome):
        if self.falhar_em == nome:
            raise RuntimeError(f"caiu em {nome}")
        self.passos.append(nome)

    def agora(self):
        self.hora += timedelta(seconds=1)
        return self.hora

    def sessao(self):
        return self.id_sessao

    def conferir_simulador_parado(self):
        if self.simulador:
            raise r.PreCondicao("pare o simulador")

    def limites(self, topicos):
        return {t: {0: (self.primeiro, 100)} for t in topicos}

    def horario(self, topico, particao, offset):
        return T0 + timedelta(minutes=offset)

    def rodando(self):
        return {j: j for j in self.no_ar}

    def savepoints(self):
        self._mudar("savepoints")
        return dict(SAVEPOINTS)

    def copiar_tabelas(self, pasta):
        self._mudar("copia")
        return {t: {"arquivo": f"{t}.copy", "linhas": 1} for t in r.TABELAS}

    def envios_abertos(self):
        return self.abertos.pop(0) if len(self.abertos) > 1 else self.abertos[0]

    def relay_no_ar(self):
        return self.relay

    def parar_relay(self):
        self._mudar("parar_relay")
        self.relay = False

    def ligar_relay(self):
        self._mudar("ligar_relay")
        self.relay = True

    def parar_jobs(self):
        self._mudar("parar_jobs")
        self.no_ar = set()

    def ler_envio(self):
        self._mudar("ler_envio")
        return self.envio

    def restaurar(self, pasta, copia, envio):
        self._mudar("restaurar")
        self.restaurado = (pasta, envio)
        self.envio = [{"alerta_id": "a1", "status_envio": "pendente"}]

    def esquecer_grupos(self, jobs):
        self._mudar("esquecer_grupos")

    def subir_jobs(self, savepoints):
        self._mudar("subir_jobs")
        self.subiu_de = savepoints
        self.no_ar = set(r.JOBS)

    def repor_envio(self, envio):
        self._mudar("repor_envio")
        self.envio = envio
        return len(envio)


@pytest.fixture
def amb(tmp_path, monkeypatch):
    monkeypatch.setenv("MONITOR_ESTADO", str(tmp_path / "estado"))
    return AmbienteFalso()


@pytest.fixture
def pasta(tmp_path):
    return tmp_path / "replay"


def _ponto(pasta, minuto, id_sessao=SESSAO):
    fim = T0 + timedelta(minutes=minuto)
    ponto = r.Ponto(fim.strftime("%Y%m%dT%H%M%SZ"), id_sessao, fim - timedelta(seconds=20), fim,
                    SAVEPOINTS, {t: {"0": minuto} for t in r.topicos_validos()},
                    {t: {"arquivo": f"{t}.copy", "linhas": 1} for t in r.TABELAS})
    r._gravar(pasta / ponto.ponto_id / "ponto.json", ponto.em_json())
    return ponto


def _executar(amb, pasta, data="2026-12-28T10:40:00+00:00"):
    plano = r.planejar(amb, pasta, None, data)
    return r.executar(amb, plano, pasta, esperar=lambda *_: amb._mudar("esperar"))


def _estado(pasta):
    return json.loads((pasta / "replay.json").read_text(encoding="utf-8"))


# ------------------------------------------------------------------ pontos


def test_guardar_ponto_copia_depois_dos_savepoints(amb, pasta):
    ponto = r.guardar_ponto(amb, pasta)
    assert amb.passos == ["savepoints", "copia"]
    assert ponto.criado_em < ponto.concluido_em
    assert set(ponto.savepoints) == set(r.JOBS) and set(ponto.copia) == set(r.TABELAS)
    assert r.ler_pontos(pasta) == [ponto]


def test_ponto_que_nao_terminou_nao_existe(amb, pasta):
    amb.falhar_em = "copia"
    with pytest.raises(RuntimeError):
        r.guardar_ponto(amb, pasta)
    assert r.ler_pontos(pasta) == []


def test_ponto_exige_os_cinco_jobs(amb, pasta):
    amb.no_ar.discard("espelho")
    with pytest.raises(r.PreCondicao, match="espelho"):
        r.guardar_ponto(amb, pasta)
    assert amb.passos == []


def test_escolhe_o_ponto_mais_recente_que_nao_passa_do_instante(pasta):
    antes, meio, depois = (_ponto(pasta, m) for m in (10, 30, 50))
    outra = _ponto(pasta, 35, "outra-sessao")
    pontos = [depois, outra, antes, meio]
    assert r.escolher(pontos, SESSAO, T0 + timedelta(minutes=40)) == meio
    assert r.escolher(pontos, SESSAO, meio.concluido_em) == meio
    # O estado do ponto do minuto 30 já passou do instante 29:50, mesmo tendo começado antes dele.
    assert r.escolher(pontos, SESSAO, meio.concluido_em - timedelta(seconds=10)) == antes
    assert r.escolher(pontos, SESSAO, T0) is None


# ------------------------------------------------------------------ plano e recusas


def test_offset_vale_o_horario_do_evento(amb, pasta):
    meio = _ponto(pasta, 30)
    _ponto(pasta, 50)
    plano = r.planejar(amb, pasta, "valido.core.parcela:0:45", None)
    assert plano.instante == T0 + timedelta(minutes=45) and plano.ponto == meio
    assert plano.mensagens == 70 * len(r.topicos_validos())
    assert plano.em_json()["parte_de"] == meio.ponto_id
    assert r.planejar(amb, pasta, "valido.core.parcela:0:5", None).em_json()["parte_de"] == r.INICIO
    assert amb.passos == [], "planejar não muda nada"


@pytest.mark.parametrize(("offset", "data", "motivo"), [
    (None, None, "ponto de partida"),
    ("valido.core.parcela:0:5", "2026-12-28T10:40:00+00:00", "ponto de partida"),
    ("cdc.core.parcela:0:5", None, "valido.core"),
    ("valido.core.parcela:5", None, "valido.core|inválido"),
    ("valido.core.parcela:0:100", None, "fora do que está disponível"),
    ("valido.core.parcela:7:1", None, "não é lido"),
    ("valido.core.pagamento:0:1", None, "não é lido"),
    (None, "2026-12-28T10:40:00", "fuso"),
    (None, "ontem", "inválida"),
    (None, "2026-12-28T23:00:00+00:00", "futuro"),
    (None, "2026-12-28T09:59:00+00:00", "anterior ao primeiro evento"),
])
def test_recusa_ponto_invalido(amb, pasta, offset, data, motivo):
    with pytest.raises(r.PreCondicao, match=motivo):
        r.planejar(amb, pasta, offset, data)
    assert amb.passos == []


def test_recusa_simulador_ligado_envio_aberto_e_job_fora(amb, pasta):
    data = "2026-12-28T10:40:00+00:00"
    amb.simulador = True
    with pytest.raises(r.PreCondicao, match="simulador"):
        r.planejar(amb, pasta, None, data)
    amb.simulador, amb.abertos = False, [3]
    with pytest.raises(r.PreCondicao, match="3 envio"):
        r.planejar(amb, pasta, None, data)
    amb.abertos = [0]
    amb.no_ar.discard("carteira")
    with pytest.raises(r.PreCondicao, match="carteira"):
        r.planejar(amb, pasta, None, data)
    assert amb.passos == []


def test_com_o_comeco_expirado_so_serve_um_ponto_guardado(amb, pasta):
    amb.primeiro = 5
    with pytest.raises(r.PreCondicao, match="expirou"):
        r.planejar(amb, pasta, None, "2026-12-28T10:40:00+00:00")
    _ponto(pasta, 30)
    assert r.planejar(amb, pasta, None, "2026-12-28T10:40:00+00:00").ponto


# ------------------------------------------------------------------ passos


COMPLETO = ["parar_relay", "parar_jobs", "ler_envio", "restaurar", "esquecer_grupos", "subir_jobs",
            "esperar", "repor_envio", "ligar_relay"]


def test_replay_completo_do_ponto_guardado(amb, pasta):
    ponto = _ponto(pasta, 30)
    antes = amb.envio
    registro = _executar(amb, pasta)
    assert amb.passos == COMPLETO
    assert amb.subiu_de == SAVEPOINTS
    assert amb.restaurado == (pasta / ponto.ponto_id, antes)
    assert amb.envio == antes, "o envio volta ao que era"
    assert registro["estado"] == _estado(pasta)["estado"] == "concluido"
    assert sessao.ler_estado("replay") == {"em_andamento": False}
    assert not (pasta / "envio.json").exists()


def test_do_inicio_sobe_sem_estado_e_sem_copia(amb, pasta):
    _executar(amb, pasta)
    assert amb.subiu_de == {} and amb.restaurado[0] is None


def test_relay_que_ja_estava_parado_continua_parado(amb, pasta):
    amb.relay = False
    _executar(amb, pasta)
    assert "ligar_relay" not in amb.passos


def test_alerta_novo_na_ultima_hora_desiste_sem_mudar_nada(amb, pasta):
    amb.abertos = [0, 1]
    with pytest.raises(r.Desistiu):
        _executar(amb, pasta)
    assert amb.passos == ["parar_relay", "ligar_relay"]
    assert sessao.ler_estado("replay") == {"em_andamento": False}
    amb.abertos = [0]
    assert r.planejar(amb, pasta, None, "2026-12-28T10:40:00+00:00").retomada is False


@pytest.mark.parametrize("onde", COMPLETO)
def test_interrupcao_em_cada_passo_e_recomeco_do_mesmo_ponto(amb, pasta, onde):
    ponto = _ponto(pasta, 30)
    antes = amb.envio
    amb.falhar_em = onde
    with pytest.raises(RuntimeError, match=onde):
        _executar(amb, pasta)
    assert _estado(pasta)["estado"] == "falhou"
    assert sessao.ler_estado("replay")["em_andamento"] is True
    if onde != "parar_relay":
        assert amb.relay is False, "nenhum alerta sai com o serving parcial"
    with pytest.raises(r.PreCondicao, match="parcial"):
        r.guardar_ponto(amb, pasta)

    amb.falhar_em = None
    amb.passos.clear()
    amb.abertos = [5]  # os recriados estão pendentes, e isso não pode impedir a retomada
    registro = _executar(amb, pasta)
    assert registro["retomada_de_replay_interrompido"] and registro["parte_de"] == ponto.ponto_id
    assert registro["estado"] == "concluido"
    assert amb.envio == antes, "vale o envio de antes da primeira tentativa"
    assert amb.relay is True


# ------------------------------------------------------------------ espera


class Relogio:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def dormir(self, s):
        self.t += s


def _esperar(amb, relogio, atraso, maximo_s=600):
    amb.atraso = atraso
    r.esperar_refeito(amb, maximo_s, 75, 5, relogio, relogio.dormir)


def test_espera_a_saida_ficar_quieta_depois_de_ler_tudo(amb):
    relogio = Relogio()
    # Lê tudo aos 60 s, e aos 100 s ainda sai um alerta no tópico que o espelho lê.
    amb.limites = lambda topicos: {t: {0: (0, 100 + (relogio.t >= 100))} for t in topicos}
    _esperar(amb, relogio, lambda: {j: 0 if relogio.t >= 60 else 9 for j in r.JOBS})
    assert 175 <= relogio.t <= 185


def test_espera_falha_se_o_atraso_nao_zera_ou_um_job_cai(amb):
    with pytest.raises(r.Falha, match="não terminou"):
        _esperar(amb, Relogio(), lambda: {j: 1 for j in r.JOBS})
    amb.no_ar.discard("posicao")
    with pytest.raises(r.Falha, match="posicao"):
        _esperar(amb, Relogio(), lambda: {j: 0 for j in r.JOBS})
