"""Carga diária de ponta a ponta: lago falso, estado em memória e Postgres de verdade."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import numpy as np
import psycopg
import pytest

from analitico import escoragem, safra
from analitico.config import Config
from analitico.estado import EstadoMemoria
from analitico.jobs import carga
from analitico.modelo import COLUNAS
from analitico.tabelas import TABELAS
from analitico.tests.conftest import HistoricoFake
from analitico.tests.test_historico import LagoFalso
from db.tests.fixtures import dsn_papel

INICIO, MEIO, FIM = date(2025, 1, 1), date(2025, 5, 31), date(2025, 6, 30)


class ModeloPeloAtraso:
    def predict_proba(self, x):
        assert list(x.columns) == COLUNAS
        p = np.clip(0.01 + x["dias_atraso"].to_numpy() / 100, 0, 1)
        return np.column_stack([1 - p, p])


class RegistroFalso:
    def __init__(self, versao: str | None = "workspace.creditpulse.pd_contrato/1") -> None:
        self.versao = versao

    def carregar(self):
        if self.versao is None:
            raise escoragem.SemModeloEmUso("alias ausente")
        return escoragem.ModeloEmUso(ModeloPeloAtraso(), self.versao)


def _historico() -> HistoricoFake:
    historico = HistoricoFake(ate=FIM)
    historico.calendario(INICIO, FIM)
    # 30 contratos na safra de janeiro do consignado (o mínimo para a curva) e alguns de fora.
    for i in range(36):
        cliente = historico.cliente(uf=("BA", "SP", "RS")[i % 3])
        mes, produto = (1, 1) if i < 30 else (2 + i % 2, 2 + i % 2)
        historico.contrato(cliente, date(2025, mes, 1 + i % 25), prazo=6, produto_id=produto,
                           atrasos={2: None} if i % 7 == 0 else ({1: 20} if i % 5 == 1 else {}))
    return historico


def _publicar(lago: LagoFalso, historico: HistoricoFake, ate: date, depois_de: date | None = None):
    for tabela in TABELAS:
        por_dia: dict[date, list] = {}
        for linha in historico.linhas[tabela]:
            por_dia.setdefault(linha["dia_simulado"], []).append(linha)
        for dia, linhas in por_dia.items():
            if dia <= ate and (depois_de is None or dia > depois_de):
                lago.particao(tabela, dia, linhas)


@pytest.fixture
def conn(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as admin:
        admin.execute("TRUNCATE serving.pd_contrato, serving.safra_mensal, "
                      "serving.roll_rate_mensal, serving.carga_diaria")
    with psycopg.connect(dsn_papel(banco_serving, "databricks_writer")) as conexao:
        yield conexao


def _dep(spark, lago, estado, conn, registro=None):
    return carga.Dependencias(spark, lago, estado, conn, registro or RegistroFalso(),
                              Config())


def _execucao(conn, execucao_id):
    linha = conn.execute(
        "SELECT status, data_referencia, dia_simulado_inicio, dia_simulado_fim, versao_modelo, "
        "motivo FROM serving.carga_diaria WHERE execucao_id = %s", (execucao_id,)).fetchone()
    conn.commit()
    return linha


def _total(conn, tabela):
    (n,) = conn.execute(f"SELECT count(*) FROM serving.{tabela}").fetchone()
    conn.commit()
    return n


def test_cargas_sucessivas_sem_dia_novo_e_dia_repetido(spark, conn, capsys):
    historico, lago = _historico(), LagoFalso()
    estado = EstadoMemoria(spark)
    estado.recriar()
    dep = _dep(spark, lago, estado, conn)

    _publicar(lago, historico, MEIO)
    primeira = carga.executar(dep, "r1")
    assert primeira["data_referencia"] == MEIO and primeira["dias"] == (INICIO, MEIO)
    assert _execucao(conn, "r1")[:4] == ("concluida", MEIO, INICIO, MEIO)

    # Dias novos: só as partições depois do último dia processado são lidas.
    _publicar(lago, historico, FIM, depois_de=MEIO)
    lago.lidos.clear()
    segunda = carga.executar(dep, "r2")
    assert segunda["dias"] == (date(2025, 6, 1), FIM)
    assert all("data=2025-06" in c for c in lago.lidos)
    assert _total(conn, "pd_contrato") == segunda["contagens"]["pd_contrato"]["inseridas"] + \
        _contar_referencia(conn, MEIO)
    # O serving fica igual ao cálculo direto sobre o estado completo.
    completo = historico.estado(spark)
    esperado = {tuple(r) for r in safra.calcular(completo["contrato"], completo["parcela"], FIM,
                                                 30).collect()}
    assert {(s, m) for s, m, *_ in esperado} == {("2025-01", "consignado")}
    gravado = conn.execute(
        "SELECT safra, modalidade, mob, qtd_contratos, saldo_inicial, over30_pct, over60_pct, "
        "over90_pct FROM serving.safra_mensal").fetchall()
    conn.commit()
    assert {tuple(r) for r in gravado} == esperado
    notas = conn.execute("SELECT pd, faixa_risco FROM serving.pd_contrato "
                         "WHERE data_referencia = %s", (FIM,)).fetchall()
    conn.commit()
    assert notas and all(Decimal("0") <= p <= Decimal("1") for p, _ in notas)

    # Sem dia novo: conclui sem mudar linha.
    lago.lidos.clear()
    terceira = carga.executar(dep, "r3")
    assert terceira["dias"] is None and terceira["contagens"] == {}
    assert _execucao(conn, "r3")[:5] == ("concluida", FIM, None, None,
                                         "workspace.creditpulse.pd_contrato/1")
    assert lago.lidos == []

    # Repetir o mesmo dia: zero linha atualizada e zero apagada nas três tabelas.
    quarta = carga.executar(dep, "r4", forcar=FIM)
    for tabela, numeros in quarta["contagens"].items():
        assert (numeros["inseridas"], numeros["atualizadas"], numeros["apagadas"]) == (0, 0, 0), \
            tabela
    eventos = [linha for linha in capsys.readouterr().err.splitlines() if '"evento"' in linha]
    for evento in ("carga_inicio", "particoes_lidas", "estado_atualizado", "sem_dia_novo",
                   "escoragem", "serving_gravado", "carga_fim"):
        assert any(f'"{evento}"' in linha for linha in eventos), evento


def _contar_referencia(conn, dia):
    (n,) = conn.execute("SELECT count(*) FROM serving.pd_contrato WHERE data_referencia = %s",
                        (dia,)).fetchone()
    conn.commit()
    return n


def test_sem_modelo_em_uso_nada_e_gravado(spark, conn):
    historico, lago = _historico(), LagoFalso()
    _publicar(lago, historico, MEIO)
    estado = EstadoMemoria(spark)
    estado.recriar()
    dep = _dep(spark, lago, estado, conn, RegistroFalso(versao=None))
    with pytest.raises(escoragem.SemModeloEmUso):
        carga.executar(dep, "r1")
    status, *_, motivo = _execucao(conn, "r1")
    assert status == "falhou" and "sem_modelo_em_uso" in motivo
    assert lago.lidos == []  # falhou antes de ler o histórico
    for tabela in ("pd_contrato", "safra_mensal", "roll_rate_mensal"):
        assert _total(conn, tabela) == 0


def test_forcar_data_depois_do_ultimo_dia_fechado_falha(spark, conn):
    historico, lago = _historico(), LagoFalso()
    _publicar(lago, historico, MEIO)
    estado = EstadoMemoria(spark)
    estado.recriar()
    dep = _dep(spark, lago, estado, conn)
    carga.executar(dep, "r1")
    with pytest.raises(ValueError, match="depois do último dia fechado"):
        carga.executar(dep, "r2", forcar=FIM)
    assert _execucao(conn, "r2")[0] == "falhou"


def test_argumentos_do_job(monkeypatch):
    chamadas = []

    class Conexao:
        def close(self):
            chamadas.append("fechou")

    monkeypatch.setattr(carga, "dependencias_do_workspace",
                        lambda: carga.Dependencias(None, None, None, Conexao(), None, Config()))
    monkeypatch.setattr(carga, "executar", lambda dep, e, f: chamadas.append((e, f)))
    assert carga.main(["--execucao=123", "--forcar-data-referencia="]) == 0
    assert carga.main(["--execucao=124", "--forcar-data-referencia=2025-06-30"]) == 0
    assert chamadas == [("123", None), "fechou", ("124", FIM), "fechou"]
