"""O replay refaz o `serving` igual, linha a linha: do início, de um ponto no meio e repetido.

Sobe a pilha inteira com o simulador no ritmo real (dia simulado de 60 s), rajadas e concentração,
para que todos os tipos de alerta entrem na comparação.
"""

from __future__ import annotations

import io
import json
import threading
from datetime import UTC, datetime

import psycopg
import pytest

from flink import comparar, operar, replay
from flink.tests.conftest import executar_sql

pytestmark = pytest.mark.lento

DIAS = 12
PONTO_APOS_DIAS = 6


def _config() -> dict:
    from simulator.tests.conftest import config_reduzida_dict

    cfg = config_reduzida_dict()
    cfg["ao_vivo"].update(segundos_por_dia=60, ritmo_originacao=20)
    cfg["rajadas"]["por_mes"] = 90
    # O histórico reduzido origina pouco: só assim o segmento passa de 30 contratos em 7 dias. A
    # concentração é curta porque o alerta só sai dois dias depois da última janela que disparou, e
    # aqui isso é a do dia 8, a primeira sem contratos do retrato.
    cfg["concentracao_ao_vivo"].update(inicio_dia=1, fim_dia=3, multiplicador=100.0)
    return cfg


def _simular(s, resultado: dict) -> None:
    from simulator import ao_vivo
    from simulator.banco import Banco
    from simulator.log_json import Log

    banco = Banco(s.captura.dsn_simulador, Log(io.StringIO()), espera_inicial_s=0.2)
    try:
        resultado.update(ao_vivo.executar(_config(), banco, banco.log, duracao_max_s=DIAS * 60))
    finally:
        banco.fechar()


class Ambiente(replay.Ambiente):
    """O de verdade, sem o Docker Compose: o jar vem da pilha de teste e não há `alert-relay`."""

    def __init__(self, s, pasta_jar):
        super().__init__(s.dsn_serving_admin, s.captura.dsn_admin, s.api())
        self.s, self.pasta_jar, self.relay = s, pasta_jar, True

    def subir_jobs(self, savepoints):
        assert self.relay is False
        assert operar.submeter(self.flink, list(replay.JOBS), lambda: self.s.jar(self.pasta_jar),
                               dict(savepoints)) == 0

    def relay_no_ar(self):
        return self.relay

    def parar_relay(self):
        self.relay = False

    def ligar_relay(self):
        self.relay = True


def _enviar_alertas(dsn: str) -> None:
    """O que o envio deixa no banco: quase tudo enviado, um que falhou e um resumo de faixa."""
    with psycopg.connect(dsn) as conn:
        conn.execute("UPDATE serving.alerta SET status_envio = 'enviado', enviado_em = now(), "
                     "mensagem_id = '123', tentativas = 1, reservado_em = now()")
        conn.execute("UPDATE serving.alerta SET status_envio = 'falhou', enviado_em = NULL, "
                     "mensagem_id = NULL, tentativas = 5, motivo = 'tempo esgotado' "
                     "WHERE alerta_id = (SELECT min(alerta_id::TEXT)::UUID FROM serving.alerta)")
        conn.execute("INSERT INTO serving.resumo_envio (resumo_id, data_referencia, complemento, "
                     "qtd_contratos, saldo_total, status_envio, enviado_em, mensagem_id) "
                     "VALUES (gen_random_uuid(), '2026-01-01', 0, 1, 1, 'enviado', now(), '9')")
        conn.execute("UPDATE serving.alerta SET resumo_id = (SELECT resumo_id "
                     "FROM serving.resumo_envio LIMIT 1) WHERE tipo = 'FAIXA_ATRASO'")


def _intocados(amb: Ambiente) -> dict:
    """O que o replay não pode mudar: envio, resumos, eventos validados e os outros jobs."""
    ativos = operar.ativos(amb.flink)
    return {
        "envio": amb.ler_envio(),
        "resumos": executar_sql(amb.dsn, "SELECT * FROM serving.resumo_envio ORDER BY resumo_id"),
        "validos": amb.limites(replay.topicos_validos()),
        "outros_jobs": {n: ativos[n]["jid"] for n in ("validador", "arquivamento")},
    }


def test_replay_deixa_o_serving_igual(streaming, tmp_path, monkeypatch):
    s = streaming(operar.ATIVOS)
    monkeypatch.setenv("KAFKA_BOOTSTRAP", s.captura.bootstrap)
    monkeypatch.setenv("MONITOR_ESTADO", str(tmp_path / "estado"))
    pasta = tmp_path / "replay"
    amb = Ambiente(s, tmp_path)

    resultado: dict = {}
    simulador = threading.Thread(target=_simular, args=(s, resultado), daemon=True)
    simulador.start()
    simulador.join(timeout=PONTO_APOS_DIAS * 60)
    ponto = replay.guardar_ponto(amb, pasta)  # com o fluxo andando
    simulador.join(timeout=DIAS * 60 + 180)
    assert not simulador.is_alive() and len(resultado["dias_fechados"]) == DIAS
    replay.esperar_refeito(amb, 900)

    _enviar_alertas(amb.dsn)
    tipos = {t for (t,) in executar_sql(amb.dsn, "SELECT DISTINCT tipo FROM serving.alerta")}
    assert tipos == {"FAIXA_ATRASO", "VELOCITY_CHECK", "CONCENTRACAO"}
    referencia, antes = comparar.retrato(amb.dsn), _intocados(amb)

    meio = datetime.now(UTC).isoformat()
    primeira = min(amb.horario(t, p, i) for t, ps in antes["validos"].items()
                   for p, (i, f) in ps.items() if i < f).isoformat()
    diferencas = {}
    for nome, data, parte_de in (("início", primeira, replay.INICIO),
                                 ("meio", meio, ponto.ponto_id),
                                 ("meio, repetido", meio, ponto.ponto_id)):
        plano = replay.planejar(amb, pasta, None, data)
        assert plano.em_json()["parte_de"] == parte_de
        registro = replay.executar(amb, plano, pasta, 900)
        print(f"RESULTADO replay={nome} inicio={registro['inicio']} fim={registro['fim']}")
        r = comparar.comparar(referencia, comparar.retrato(amb.dsn))
        assert all(t["linhas_a"] for t in r["tabelas"].values()), "nenhuma tabela vazia"
        if not r["ok"]:
            print(f"RESULTADO diferenca={nome} " + json.dumps(
                {n: t for n, t in r["tabelas"].items() if not t["ok"]}, ensure_ascii=False))
            diferencas[nome] = {n: t for n, t in r["tabelas"].items() if not t["ok"]}
        assert _intocados(amb) == antes, nome
        assert amb.relay is True
    assert not diferencas, diferencas
