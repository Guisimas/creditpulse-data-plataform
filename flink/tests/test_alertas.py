"""Testes de `flink/alertas.py`: agenda, casamento, falsos por hora e ids."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta

import psycopg
import pytest

from flink import alertas as al
from simulator.configuracao import carregar, fim_do_historico
from simulator.dominio.rajadas import rajadas_do_dia

CFG = carregar(hoje_real=date(2026, 6, 1))
FIM = fim_do_historico(CFG)
DIAS = [FIM + timedelta(days=n) for n in range(1, 61)]


def test_alerta_id_igual_aos_vetores_do_java():
    assert al.alerta_id("FAIXA_ATRASO", "contrato:123", "2026-03-15") == \
        "78c4b0da-a773-5277-b93e-a8193882c00d"
    assert al.alerta_id("VELOCITY_CHECK", "cpf:42", "2026-03-15T10:00:00") == \
        "0b3c2243-c656-515d-b968-cf78449d80e4"


def test_mascara_igual_a_do_java():
    assert al.mascarar_cpf("123.456.789-09") == "***.456.789-**"
    assert al.mascarar_cpf("123") == "***.***.***-**"


def test_agenda_recalculada_com_a_mesma_semente():
    agenda = al.agenda_rajadas(CFG, DIAS)
    esperado = sum(len(rajadas_do_dia(CFG, d)) for d in DIAS)
    assert len(agenda) == esperado > 0
    assert al.agenda_rajadas(CFG, DIAS) == agenda  # determinística
    for r in agenda:
        assert r.fim - r.inicio == timedelta(minutes=CFG["rajadas"]["janela_minutos_simulados"],
                                             seconds=-1)
        assert r.inicio.date() == r.dia


def test_toda_rajada_cabe_numa_janela_hop_do_velocity():
    """ADR 012, decisão 18: com a janela HOP alinhada ao passo, só cabem juntas com certeza as
    propostas espalhadas por até `janela - passo`; com mais, uma rajada pode escapar."""
    import tomllib

    from flink.operar import REGRAS

    v = tomllib.loads(REGRAS.read_text(encoding="utf-8"))["velocity"]
    garantido = timedelta(minutes=v["janela_minutos"] - v["passo_minutos"])
    for r in al.agenda_rajadas(CFG, DIAS):
        assert r.fim - r.inicio < garantido, (r.dia, r.indice)
        # Alguma janela alinhada ao passo contém [inicio, fim].
        passo = timedelta(minutes=v["passo_minutos"])
        meia_noite = datetime.combine(r.inicio.date(), datetime.min.time(), tzinfo=r.inicio.tzinfo)
        abertura = meia_noite + passo * ((r.inicio - meia_noite) // passo)
        assert abertura + timedelta(minutes=v["janela_minutos"]) > r.fim


def _rajada(tipo="cpf", entidade="42", inicio=datetime(2026, 2, 1, 10, 0, tzinfo=UTC)):
    r = al.RajadaAgendada(inicio.date(), 0, tipo, 6, inicio, inicio + timedelta(minutes=10))
    r.entidade = entidade
    r.cpf_mascarado = "***.456.789-**" if tipo == "cpf" else None
    return r


def _alerta_para(r, inicio=None, entidade_id=None, cliente_id=None):
    inicio = inicio or r.inicio - timedelta(minutes=5)
    janela = inicio.strftime("%Y-%m-%dT%H:%M:%S")
    chave = f"{r.tipo}:{cliente_id or r.entidade}"
    return al.Alerta(al.alerta_id("VELOCITY_CHECK", chave, janela), "VELOCITY_CHECK", r.tipo,
                     entidade_id or (r.cpf_mascarado if r.tipo == "cpf" else r.entidade),
                     inicio.replace(tzinfo=None),
                     (r.fim + timedelta(minutes=5)).replace(tzinfo=None))


def test_casa_por_entidade_e_sobreposicao():
    r1, r2 = _rajada(), _rajada("dispositivo", "aparelho-9")
    a1, a2 = _alerta_para(r1), _alerta_para(r2)
    deslocado = _alerta_para(_rajada(inicio=datetime(2026, 2, 1, 15, 0, tzinfo=UTC)))
    resultado = al.casar_rajadas([r1, r2], [a1, a2, deslocado])
    assert r1.alertas == [a1.alerta_id] and r2.alertas == [a2.alerta_id]
    assert resultado["falsos"] == [deslocado.alerta_id]
    assert resultado["ids_divergentes"] == []


def test_alerta_id_sobre_o_cpf_e_divergente():
    r = _rajada()
    a = _alerta_para(r, cliente_id="***.456.789-**")
    assert al.casar_rajadas([r], [a])["ids_divergentes"] == [a.alerta_id]


def _concentracao(segmento):
    return al.Alerta("c-" + segmento, "CONCENTRACAO", "segmento", segmento, None, None)


def test_criterio_ok_segue_rajadas_e_concentracao():
    periodo = al.periodo_concentracao(CFG)
    assert periodo["segmento"] == "BA/pessoal"
    assert periodo["inicio"] == FIM + timedelta(days=30)
    r = _rajada()
    alertas = [_alerta_para(r), _concentracao("BA/pessoal")]
    dias = DIAS[:45]
    assert al.relatorio([r], alertas, dias, periodo, 0)["ok"] is True
    # Rajada sem alerta.
    assert al.relatorio([r, _rajada("dispositivo", "x")], alertas, dias, periodo, 0)["ok"] is False
    # Outro segmento com alerta de concentração.
    outro = alertas + [_concentracao("SP/pessoal")]
    assert al.relatorio([r], outro, dias, periodo, 0)["ok"] is False
    # Alerta no retrato.
    assert al.relatorio([r], alertas, dias, periodo, 1)["ok"] is False


def test_falsos_contados_por_hora_simulada():
    r = _rajada()
    falsos = [_alerta_para(_rajada(entidade=str(i), inicio=datetime(2026, 2, 2, 10, i, tzinfo=UTC)))
              for i in range(30)]
    for a in falsos:
        a.entidade_id = f"***.000.{a.alerta_id[:3]}-**"
    rel = al.relatorio([r], [_alerta_para(r)] + falsos, DIAS[:1], None, 0)
    assert rel["falsos_por_hora_simulada"] == round(30 / 24, 3)
    assert rel["ok"] is False
    rel = al.relatorio([r], [_alerta_para(r)] + falsos[:20], DIAS[:1], None, 0)
    assert rel["ok"] is True


def test_alertas_do_retrato_separados_pela_janela():
    antes = al.Alerta("a", "VELOCITY_CHECK", "cpf", "x", datetime(2025, 6, 1), datetime(2025, 6, 1))
    depois = al.Alerta("b", "VELOCITY_CHECK", "cpf", "x",
                       datetime.combine(FIM + timedelta(days=2), datetime.min.time()),
                       datetime.combine(FIM + timedelta(days=2), datetime.min.time()))
    ao_vivo, retrato = al.separar_retrato([antes, depois], FIM)
    assert [a.alerta_id for a in ao_vivo] == ["b"] and retrato == 1


def _arquivo_marcada(caminho, r):
    caminho.write_text(json.dumps({
        "tipo": r.tipo, "propostas": r.propostas, "entidade_id": r.entidade,
        "inicio": r.inicio.isoformat(), "fim": r.fim.isoformat(),
        "commit_em": "2026-12-27T00:00:00.000+00:00"}), encoding="utf-8")
    return caminho


def test_rajada_marcada_casa_e_nao_conta_como_falsa(tmp_path):
    provocada = _rajada("dispositivo", "aparelho-9")
    alerta = _alerta_para(provocada)
    sem = al.relatorio([], [alerta], DIAS[:1], None, 0)
    assert sem["alertas_falsos"] == [alerta.alerta_id]
    marcadas = al.ler_marcadas([_arquivo_marcada(tmp_path / "r.json", provocada)])
    com = al.relatorio(marcadas, [alerta], DIAS[:1], None, 0)
    assert com["alertas_falsos"] == [] and com["ids_divergentes"] == [] and com["ok"] is True
    assert com["rajadas"][0]["marcada"] is True
    # Provocada e sem alerta também reprova.
    perdida = al.relatorio(al.ler_marcadas([tmp_path / "r.json"]), [], DIAS[:1], None, 0)
    assert perdida["rajadas_sem_alerta"] == ["marcada#0"] and perdida["ok"] is False


def test_rajada_marcada_ilegivel(tmp_path):
    (tmp_path / "r.json").write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="ilegível"):
        al.ler_marcadas([tmp_path / "r.json"])


def test_entidade_da_marcada_nao_e_confundida_com_a_da_agenda(banco_migrado):
    inicio = datetime(2026, 2, 1, 10, 0, tzinfo=UTC)
    with psycopg.connect(banco_migrado, autocommit=True) as conn:
        ids = [conn.execute(
            "INSERT INTO core.cliente (cpf, nome, data_nascimento, uf, municipio, renda_mensal, "
            "score_bureau) VALUES (%s, 'Teste', '1990-01-01', 'SP', 'São Paulo', 5000, 700) "
            "RETURNING cliente_id", (cpf,)).fetchone()[0]
            for cpf in ("12345678909", "98765432100")]
        for cliente, quantas in zip(ids, (6, 7), strict=True):
            for i in range(quantas):
                conn.execute(
                    "INSERT INTO core.proposta (cliente_id, produto_id, dispositivo_id, canal, "
                    "valor_solicitado, prazo_meses, status, criado_em) VALUES (%s, "
                    "(SELECT min(produto_id) FROM core.produto), gen_random_uuid(), 'app', 1000, "
                    "12, 'em_analise', %s)", (cliente, inicio + timedelta(minutes=i)))
    agendada = _rajada(entidade=None)
    agendada.cpf_mascarado = None
    marcada = _rajada(entidade=str(ids[1]))
    marcada.marcada, marcada.cpf_mascarado = True, None
    al.entidades_das_rajadas(banco_migrado, [agendada, marcada])
    assert agendada.entidade == str(ids[0])
    assert agendada.cpf_mascarado == "***.456.789-**"
    assert marcada.cpf_mascarado == "***.654.321-**"
