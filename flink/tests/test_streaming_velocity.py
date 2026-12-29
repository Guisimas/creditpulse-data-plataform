"""Integração das rajadas (ADR 012, decisão 15): toda rajada ao vivo gera alerta.

O simulador roda no ritmo real (dia simulado de 60 s), porque a ordem das propostas no `velocity`
depende dele, com rajadas mais frequentes que o padrão. O último dia fica fora da conferência: o
watermark só passa do fim dele com propostas do dia seguinte.
"""

from __future__ import annotations

import io
import threading
from datetime import timedelta

import pytest

from flink import alertas as al
from flink.tests.conftest import esperar_ate, executar_sql

pytestmark = pytest.mark.lento

JOBS = ["validador", "velocity", "espelho"]
DIAS = 9
RAJADAS_POR_MES = 90


@pytest.fixture(scope="module")
def s(streaming):
    return streaming(JOBS)


def _config() -> dict:
    from simulator.tests.conftest import config_reduzida_dict

    cfg = config_reduzida_dict()
    cfg["ao_vivo"].update(segundos_por_dia=60, ritmo_originacao=20)
    cfg["rajadas"]["por_mes"] = RAJADAS_POR_MES
    return cfg


def _simular(s, cfg: dict, resultado: dict) -> None:
    from simulator import ao_vivo
    from simulator.banco import Banco
    from simulator.log_json import Log

    # A agenda de rajadas não muda o histórico já carregado, só os dias ao vivo.
    banco = Banco(s.captura.dsn_simulador, Log(io.StringIO()), espera_inicial_s=0.2)
    try:
        resultado.update(ao_vivo.executar(cfg, banco, banco.log, duracao_max_s=DIAS * 60))
    finally:
        banco.fechar()


def _propostas_no_topico(s) -> list[dict]:
    """As inserções de `valido.core.proposta`, na ordem de cada partição."""
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer

    topico = "valido.core.proposta"
    ler = AvroDeserializer(SchemaRegistryClient({"url": s.captura.registro}))
    c = Consumer({"bootstrap.servers": s.captura.bootstrap, "group.id": "teste-velocity",
                  "enable.auto.commit": False, "enable.partition.eof": True})
    particoes = list(c.list_topics(topico, timeout=15).topics[topico].partitions)
    c.assign([TopicPartition(topico, p, 0) for p in particoes])
    fim: set[int] = set()
    linhas = []
    while len(fim) < len(particoes):
        m = c.poll(10)
        assert m is not None, "o tópico parou de responder"
        if m.error():
            fim.add(m.partition())
            continue
        v = ler(m.value(), None) if m.value() else None
        if v and v["op"] == "c":
            linhas.append({**v, "particao": m.partition(), "offset": m.offset(),
                           "gravado_ms": m.timestamp()[1]})
    c.close()
    return linhas


def _diagnostico(s, perdidas: list[al.RajadaAgendada]) -> None:
    linhas = _propostas_no_topico(s)
    atrasos = []
    maximo: dict[int, object] = {}
    for v in sorted(linhas, key=lambda v: (v["particao"], v["offset"])):
        antes = maximo.get(v["particao"])
        if antes is not None and v["criado_em"] < antes:
            atrasos.append((antes - v["criado_em"]).total_seconds() / 60)
        maximo[v["particao"]] = max(antes or v["criado_em"], v["criado_em"])
    print(f"DIAGNOSTICO propostas={len(linhas)} fora_de_ordem={len(atrasos)} "
          f"mais_de_1_min={sum(a > 1 for a in atrasos)} maior_min={max(atrasos, default=0):.1f}")
    for r in perdidas:
        coluna = "cliente_id" if r.tipo == "cpf" else "dispositivo_id"
        dela = [v for v in linhas if str(v[coluna]) == r.entidade]
        print(f"DIAGNOSTICO rajada {r.dia}#{r.indice} {r.tipo} agendadas={r.propostas} "
              f"no_topico={len(dela)}",
              [(v["criado_em"].strftime("%H:%M:%S"), v["particao"], v["offset"], v["gravado_ms"])
               for v in sorted(dela, key=lambda v: v["criado_em"])])


def test_toda_rajada_ao_vivo_gera_alerta(s):
    cfg = _config()
    resultado: dict = {}
    thread = threading.Thread(target=_simular, args=(s, cfg, resultado), daemon=True)
    thread.start()
    thread.join(timeout=DIAS * 60 + 180)
    assert not thread.is_alive() and len(resultado["dias_fechados"]) == DIAS
    dias = resultado["dias_fechados"][:-1]
    agenda = al.agenda_rajadas(cfg, dias)
    al.entidades_das_rajadas(s.captura.dsn_admin, agenda)
    assert agenda and all(r.entidade for r in agenda)

    def perdidas() -> list[al.RajadaAgendada]:
        for r in agenda:
            r.alertas.clear()
        al.casar_rajadas(agenda, al.ler_alertas(s.dsn_serving_admin))
        return [r for r in agenda if not r.alertas]

    try:
        esperar_ate(lambda: not perdidas(), timeout_s=90, passo_s=5)
    except TimeoutError:
        pass
    faltam = perdidas()
    print(f"RESULTADO rajadas={len(agenda)} com_alerta={len(agenda) - len(faltam)}")
    _diagnostico(s, faltam)
    assert not faltam, [f"{r.dia}#{r.indice}" for r in faltam]
    # Nenhum alerta de rajada fora da agenda (o último dia pode já ter alertado). Na suíte
    # completa a pilha é da sessão: o velocity lê o tópico desde o início e alerta também as
    # rajadas dos dias ao vivo de módulos anteriores, que não estão nesta agenda. Só contam os
    # alertas dos dias deste teste.
    from simulator.dominio.propostas import instante

    limite = al.agenda_rajadas(cfg, [dias[-1] + timedelta(days=1)])
    al.entidades_das_rajadas(s.captura.dsn_admin, limite)
    inicio = al._utc(instante(dias[0], 0))
    todos = al.ler_alertas(s.dsn_serving_admin)
    deste = [a for a in todos if a.janela_fim is None or al._utc(a.janela_fim) >= inicio]
    anteriores = sorted({al._utc(a.janela_fim).date().isoformat() for a in todos
                         if a not in deste and a.tipo == "VELOCITY_CHECK"})
    print(f"DIAGNOSTICO alertas_de_dias_anteriores={len(todos) - len(deste)} "
          f"dias={anteriores} inicio_do_teste={inicio.isoformat()}")
    falsos = al.casar_rajadas(agenda + limite, deste)["falsos"]
    assert falsos == []
    reprovadas = executar_sql(s.dsn_serving_admin, "SELECT count(*) FROM serving.alerta "
                              "WHERE entidade_tipo = 'cpf' AND entidade_id ~ '[0-9]{11}'")
    assert reprovadas == [(0,)]
