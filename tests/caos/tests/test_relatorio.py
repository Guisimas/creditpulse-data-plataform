"""Regras do relatório de caos e os três roteiros sobre um ambiente falso, com relógio próprio."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from flink import operar
from tests.caos import caso1, caso2, caso3, comum

T0 = datetime(2026, 12, 28, 12, tzinfo=UTC)


class Falso:
    """Um pipeline que volta sozinho `volta_em` segundos depois da falha."""

    def __init__(self, volta_em=40):
        self.t, self.volta_em = 0.0, volta_em
        self.fora_ate = -1.0
        self.fonte = False
        self.parado = False
        self.fonte_desde = 0.0
        self.jid = "a"
        self.nreinicios = 0
        self.rajada_em = None
        self.acoes: list[str] = []
        self.banco = T0 - timedelta(days=1)
        self.reiniciar_banco_em = None
        self.retrato_novo = 0
        self.diferencas: list = []
        self.duplicadas: list = []
        self.restaurado = 7
        self.serving = "igual"
        self.gravados = 5
        self.linhas_a_mais = 0

    # relógio
    def agora(self):
        return T0 + timedelta(seconds=self.t)

    def dormir(self, s):
        self.t += s
        if self.reiniciar_banco_em is not None and self.t >= self.reiniciar_banco_em:
            self.reiniciar_banco_em = None
            self.falhou()
            self.banco_volta = self.t + 20

    def falhou(self):
        self.fora_ate = self.t + self.volta_em
        self.nreinicios += 1

    @property
    def fora(self):
        return self.t < self.fora_ate

    # leituras
    def metrica(self, nome):
        return {"creditpulse_conector_ativo": 1, "creditpulse_replay_em_andamento": 0}.get(nome)

    def simuladores(self):
        return ["x"] if self.fonte else []

    def jids(self):
        return {} if self.fora else dict.fromkeys(operar.ATIVOS, self.jid)

    def conector(self):
        return ({"conector": "STOPPED", "tarefas": []} if self.parado
                else {"conector": "RUNNING", "tarefas": ["RUNNING"]})

    def lag(self, jobs=tuple(operar.ATIVOS)):
        return {f"flink-{j}": 0 for j in jobs}

    def lsn(self):
        return "0/1"

    def captura_chegou(self, _):
        return not self.parado

    def api_com_dado(self):
        return True

    def relay_saudavel(self):
        return True

    def reinicios(self):
        return {f"job:{j}": self.nreinicios for j in operar.ATIVOS}

    def banco_no_ar_desde(self):
        volta = getattr(self, "banco_volta", None)
        if volta is None:
            return self.banco
        return None if self.t < volta else T0 + timedelta(seconds=volta)

    def marco_da_fonte(self):
        return self.t if self.fonte else 0

    def envio_do_alerta(self, _):
        if self.rajada_em is None or not self.fonte or self.t < self.fonte_desde + 30:
            return None
        return "enviado"

    def envios_abertos(self):
        return 0

    def posicao_do_conector(self):
        return {"lsn": 1}

    def eventos_de_retrato(self):
        return 100 + self.retrato_novo

    def ultimo_checkpoint(self, _):
        return {"id": 7}

    def checkpoint_restaurado(self, job):
        return {"job": job, "id": self.restaurado}

    def reconciliar(self):
        return {"diferencas": self.diferencas}

    def identificadores(self):
        a_mais = self.linhas_a_mais if self.acoes else 0
        return {"alerta": {"emitidos": 5, "gravados": self.gravados,
                           "fora_do_topico": 30 + a_mais}}

    def entrega(self):
        return {"mensagens_duplicadas": self.duplicadas, "invariante_resumos": {"divergencias": []}}

    # ações
    def ligar_fonte(self):
        self.fonte, self.fonte_desde = True, self.t
        self.acoes.append("ligar_fonte")

    def parar_fonte(self):
        self.fonte = False

    def parar_conector(self):
        self.parado = True

    def retomar_conector(self):
        self.parado = False

    def rajada(self):
        self.rajada_em = self.t
        self.acoes.append("rajada")
        return "aparelho"

    def guardar_ponto(self):
        self.acoes.append("ponto")
        return "p1"

    def derrubar_taskmanager(self):
        self.acoes.append("kill")
        self.falhou()

    def retrato(self):
        return self.serving

    def refazer_por_replay(self):
        assert not self.fonte
        self.acoes.append("replay")
        self.serving = getattr(self, "serving_do_replay", self.serving)
        return "p1"


@pytest.fixture(autouse=True)
def _comparar(monkeypatch):
    monkeypatch.setattr(caso2.comparar, "comparar", lambda a, b: {"ok": a == b})


def _rodar(caso, amb, pasta):
    roteiro = {1: caso1, 2: caso2, 3: caso3}[caso].roteiro
    codigo = comum.executar(caso, roteiro, amb, pasta)
    arquivos = sorted(pasta.glob("*.json"))
    return codigo, json.loads(arquivos[-1].read_text(encoding="utf-8")) if arquivos else None


def _preparar(caso):
    amb = Falso()
    if caso == 3:
        amb.reiniciar_banco_em = 150
    return amb


@pytest.mark.parametrize("caso", [1, 2, 3])
def test_aprovado(caso, tmp_path):
    codigo, r = _rodar(caso, _preparar(caso), tmp_path)
    assert codigo == 0 and r["ok"] is True, r["reprovado_por"]
    assert r["inicio"] < r["falha_em"] <= r["fim_falha_em"] <= r["recuperado_em"]
    assert 0 <= r["segundos_ate_normalizar"] <= 600 and r["intervencao_manual"] is False
    assert r["mensagens_repetidas"] == 0


def test_a_captura_tem_um_prazo_para_alcancar_o_banco(tmp_path):
    amb = _preparar(1)
    amb.captura_chegou = lambda _: amb.t >= 15 and not amb.parado
    codigo, r = _rodar(1, amb, tmp_path)
    assert codigo == 0, r


def test_roteiro_do_caso_2_mata_com_a_janela_aberta_e_compara_com_o_replay(tmp_path):
    amb = _preparar(2)
    _, r = _rodar(2, amb, tmp_path)
    assert amb.acoes == ["ligar_fonte", "ponto", "rajada", "kill", "ligar_fonte", "replay"]
    assert r["reinicios_automaticos"][0]["vezes"] == 1
    assert r["checkpoint_retomado"] == {"job": "velocity", "id": 7, "primeiro_com_a_rajada": 7}


def test_caso_3_conta_o_prazo_da_primeira_conexao_e_nao_da_queda(tmp_path):
    _, r = _rodar(3, _preparar(3), tmp_path)
    queda = datetime.fromisoformat(r["fim_falha_em"]) - datetime.fromisoformat(r["falha_em"])
    assert queda >= timedelta(seconds=20)
    assert r["alerta_novo"] == "enviado"


@pytest.mark.parametrize(("caso", "mudanca", "motivo"), [
    (1, {"retrato_novo": None}, "refez o retrato"),
    (1, {"diferencas": [{"tabela": "x"}]}, "reconciliação"),
    (1, {"gravados": 4}, "identificadores"),
    (1, {"linhas_a_mais": 1}, "nenhum tópico tem"),
    (1, {"duplicadas": ["m"]}, "mensagens repetidas"),
    (2, {"restaurado": 6}, "checkpoint"),
    (2, {"serving_do_replay": "outro"}, "serving difere"),
    (2, {"volta_em": 700}, "600 s"),
    (3, {"volta_em": 700}, "600 s"),
])
def test_reprovado_guarda_o_relatorio(caso, mudanca, motivo, tmp_path):
    amb = _preparar(caso)
    if "retrato_novo" in mudanca:
        original = amb.retomar_conector
        amb.retomar_conector = lambda: (original(), setattr(amb, "retrato_novo", 1))
    else:
        for nome, valor in mudanca.items():
            setattr(amb, nome, valor)
    codigo, r = _rodar(caso, amb, tmp_path)
    assert codigo == 1 and r["ok"] is False
    assert any(motivo in f for f in r["reprovado_por"]), r["reprovado_por"]
    assert amb.fonte is False, "a fonte ligada pelo teste não pode ficar para trás"


def test_job_submetido_por_alguem_reprova(tmp_path):
    amb = _preparar(1)
    original = amb.retomar_conector
    amb.retomar_conector = lambda: (original(), setattr(amb, "jid", "b"))
    codigo, r = _rodar(1, amb, tmp_path)
    assert codigo == 1 and "houve intervenção manual" in r["reprovado_por"]


@pytest.mark.parametrize("estado", [
    {"fonte": True}, {"parado": True}, {"fora_ate": 1e9}, {"metrica": lambda _: None},
    {"envios_abertos": lambda: 1}, {"relay_saudavel": lambda: 1 / 0}])
def test_pre_condicao_nao_provoca_falha_nem_grava(estado, tmp_path):
    amb = _preparar(2)
    for nome, valor in estado.items():
        setattr(amb, nome, valor)
    codigo, r = _rodar(2, amb, tmp_path)
    assert codigo == 2 and r is None and amb.acoes == []


def test_relatorio_nunca_e_sobrescrito(tmp_path):
    _rodar(1, _preparar(1), tmp_path)
    primeiro = (tmp_path / "caos-1.json").read_bytes()
    _rodar(1, _preparar(1), tmp_path)
    assert len(list(tmp_path.glob("caos-1*.json"))) == 2
    assert (tmp_path / "caos-1.json").read_bytes() == primeiro
