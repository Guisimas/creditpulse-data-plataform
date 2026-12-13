"""Reconciliação tópicos × banco (data-model.md, seções 1.3 e 3.1; research C10, C11)."""

from __future__ import annotations

from decimal import Decimal

import pytest

from connect.reconciliar import (
    TABELAS,
    ContagemRetrato,
    EstadoTabela,
    Evento,
    comparar,
    relatorio_retrato,
)


def ev(op, chave, lsn=1, **valores) -> Evento:
    return Evento(tabela="contrato", chave=chave, op=op, lsn=lsn, valores=valores or None)


def tomb(chave) -> Evento:
    return Evento(tabela="contrato", chave=chave, op=None, lsn=None, valores=None)


# ------------------------------------------------------------------ retrato


def test_retrato_conta_op_r_e_repetidos():
    contagem = ContagemRetrato()
    for chave in (1, 2, 3, 2):
        contagem.aplicar(ev("r", chave, lsn=10))
    contagem.aplicar(ev("c", 4, lsn=11))  # streaming não entra na contagem do retrato
    assert contagem.linhas["contrato"] == 3
    assert contagem.repetidos["contrato"] == 1


def test_relatorio_do_retrato_ok_so_com_contagem_igual():
    contagem = ContagemRetrato()
    for chave in (1, 2):
        contagem.aplicar(ev("r", chave))
    banco = {t: 0 for t in TABELAS} | {"contrato": 2}
    r = relatorio_retrato(contagem, banco)
    assert r["ok"] is True
    assert r["modo"] == "retrato"
    banco["contrato"] = 3
    assert relatorio_retrato(contagem, banco)["ok"] is False


def test_colunas_reconciliadas_do_data_model():
    assert TABELAS["contrato"].colunas == ("valor_principal", "saldo_devedor")
    assert TABELAS["parcela"].colunas == ("valor_parcela", "valor_pago")
    assert TABELAS["calendario_operacional"].colunas == ()
    assert TABELAS["cliente"].chave == "cliente_id"


# ------------------------------------------------------------------ estado


def test_ultima_mensagem_por_chave_vence():
    e = EstadoTabela("contrato")
    e.aplicar(ev("c", 1, lsn=1, valor_principal=Decimal("100.00"), saldo_devedor=Decimal("100.00")))
    e.aplicar(ev("u", 1, lsn=2, valor_principal=Decimal("100.00"), saldo_devedor=Decimal("80.50")))
    assert e.contagem() == 1
    assert e.somas() == {"valor_principal": Decimal("100.00"), "saldo_devedor": Decimal("80.50")}


def test_remocao_e_marca_apagam_a_chave():
    e = EstadoTabela("contrato")
    e.aplicar(ev("c", 1, lsn=1, valor_principal=Decimal("1"), saldo_devedor=Decimal("1")))
    e.aplicar(ev("c", 2, lsn=2, valor_principal=Decimal("2"), saldo_devedor=Decimal("2")))
    e.aplicar(ev("d", 1, lsn=3))
    e.aplicar(tomb(1))
    e.aplicar(tomb(2))  # marca sozinha também apaga
    assert e.contagem() == 0


def test_repetido_contado_sem_mudar_o_estado():
    e = EstadoTabela("contrato")
    primeiro = ev("u", 1, lsn=5, valor_principal=Decimal("10"), saldo_devedor=Decimal("9"))
    e.aplicar(primeiro)
    e.aplicar(ev("u", 1, lsn=5, valor_principal=Decimal("10"), saldo_devedor=Decimal("9")))
    assert e.repetidos == 1
    assert e.somas()["saldo_devedor"] == Decimal("9")


def test_repetido_do_retrato_pela_chave_aplica_o_valor_mais_novo():
    """Retrato refeito depois de uma queda: a mesma chave volta com o valor atual."""
    e = EstadoTabela("contrato")
    e.aplicar(ev("r", 1, lsn=1, valor_principal=Decimal("1"), saldo_devedor=Decimal("1")))
    e.aplicar(ev("r", 1, lsn=9, valor_principal=Decimal("1"), saldo_devedor=Decimal("0.50")))
    assert e.repetidos == 1
    assert e.somas()["saldo_devedor"] == Decimal("0.50")


def test_comparar_exige_diferenca_zero_e_soma_exata():
    estado = {t: EstadoTabela(t) for t in TABELAS}
    estado["contrato"].aplicar(
        ev("c", 1, valor_principal=Decimal("0.10"), saldo_devedor=Decimal("0.20"))
    )
    banco = {t: {"linhas": 0, "somas": {c: Decimal("0") for c in TABELAS[t].colunas}}
             for t in TABELAS}
    banco["contrato"] = {"linhas": 1, "somas": {"valor_principal": Decimal("0.10"),
                                                "saldo_devedor": Decimal("0.20")}}
    r = comparar(estado, banco, lsn_estavel="0/1")
    assert r["ok"] is True
    linha = next(t for t in r["tabelas"] if t["tabela"] == "contrato")
    assert linha["somas"]["saldo_devedor"] == {"banco": "0.20", "topico": "0.20"}
    banco["contrato"]["somas"]["saldo_devedor"] = Decimal("0.21")
    assert comparar(estado, banco, lsn_estavel="0/1")["ok"] is False


@pytest.mark.parametrize("op", ["c", "u", "r"])
def test_evento_sem_after_e_erro(op):
    e = EstadoTabela("contrato")
    with pytest.raises(ValueError):
        e.aplicar(Evento(tabela="contrato", chave=1, op=op, lsn=1, valores=None))


def test_simulador_ligado_e_pre_condicao(monkeypatch):
    """T035: o banco mudou entre as duas leituras → `SimuladorLigado` (saída 2 no CLI)."""
    from connect import reconciliar

    marcos = iter([(10, 20, "2026-01-01"), (11, 20, "2026-01-01")])
    monkeypatch.setattr(reconciliar, "marco_simulador", lambda dsn: next(marcos))
    with pytest.raises(reconciliar.SimuladorLigado):
        reconciliar.conferir_simulador_parado("dsn", 30, dormir=lambda s: None)


def test_simulador_parado_passa(monkeypatch):
    from connect import reconciliar

    monkeypatch.setattr(reconciliar, "marco_simulador", lambda dsn: (10, 20, "2026-01-01"))
    reconciliar.conferir_simulador_parado("dsn", 30, dormir=lambda s: None)


def test_log_da_reconciliacao_traz_o_lsn_estavel(monkeypatch, capsys):
    """Constitution VI: o log carrega a chave de rastreio da captura (posição no WAL)."""
    import io
    import json

    from connect import log_json, reconciliar

    saida = io.StringIO()
    monkeypatch.setattr(reconciliar, "log", log_json.Log("connect", saida))
    monkeypatch.setattr("db.conexao.dsn_debezium", lambda: "dsn")
    relatorio = {"modo": "estado", "lsn_estavel": "0/1A2B3C4D", "ok": True, "tabelas": []}
    monkeypatch.setattr(reconciliar, "reconciliar_estado", lambda *a, **k: relatorio)
    assert reconciliar.main([]) == 0
    evento = json.loads(saida.getvalue().splitlines()[-1])
    assert evento["evento"] == "reconciliacao_concluida"
    assert evento["lsn_estavel"] == "0/1A2B3C4D"


def test_main_devolve_2_com_simulador_ligado(monkeypatch):
    from connect import reconciliar

    monkeypatch.setattr("db.conexao.dsn_debezium", lambda: "dsn")

    def ligado(*a, **k):
        raise reconciliar.SimuladorLigado("mudou")

    monkeypatch.setattr(reconciliar, "reconciliar_estado", ligado)
    assert reconciliar.main([]) == 2


def test_evidencia_before_avalia_colunas_obrigatorias():
    from connect.evidencia_before import avaliar

    alteracoes = [
        {"before": {"contrato_id": 1, "saldo_devedor": Decimal("1"), "status": "ativo"}},
        {"before": {"contrato_id": 2, "saldo_devedor": None, "status": "ativo"}},
        {"before": None},
    ]
    assert avaliar(alteracoes, ["contrato_id", "saldo_devedor", "status"]) == {
        "alteracoes": 3, "before_completo": 1,
    }
