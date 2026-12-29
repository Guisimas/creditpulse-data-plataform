"""Rajada marcada sobre um histórico reduzido, com o simulador parado e ligado."""

from __future__ import annotations

import io
import json
import threading
import time
from collections.abc import Iterator
from datetime import datetime, timedelta

import psycopg
import pytest

from db.tests.fixtures import apagar_banco
from simulator import rajada_marcada
from simulator.ao_vivo import planejar_dia
from simulator.pagamento_marcado import PreCondicao, dia_corrente
from simulator.tests.conftest import carregar_reduzida, novo_banco_migrado
from simulator.tests.test_ao_vivo import config_ao_vivo, rodar_ao_vivo

REGRA = rajada_marcada.regra_velocity()


@pytest.fixture(scope="module")
def carteira(postgres_servidor: str) -> Iterator[tuple[str, str]]:
    """Histórico reduzido só deste módulo (os testes gravam propostas)."""
    admin, simulador = novo_banco_migrado(postgres_servidor)
    carregar_reduzida(simulador, saida=io.StringIO())
    yield admin, simulador
    apagar_banco(postgres_servidor, psycopg.conninfo.conninfo_to_dict(admin)["dbname"])


def _contagens(admin: str) -> tuple[int, int, int]:
    with psycopg.connect(admin) as conn:
        return conn.execute("SELECT (SELECT count(*) FROM core.cliente), "
                            "(SELECT count(*) FROM core.contrato), "
                            "(SELECT count(*) FROM core.proposta)").fetchone()


def _da_rajada(admin: str, resultado: dict) -> list[tuple]:
    coluna = "cliente_id" if resultado["tipo"] == "cpf" else "dispositivo_id"
    with psycopg.connect(admin) as conn:
        return conn.execute(
            "SELECT cliente_id, dispositivo_id, status, motivo_recusa, criado_em, proposta_id "
            f"FROM core.proposta WHERE {coluna}::TEXT = %s AND criado_em BETWEEN %s AND %s "
            "ORDER BY criado_em",
            (resultado["entidade_id"], resultado["inicio"], resultado["fim"])).fetchall()


def test_momentos_cabem_numa_janela_da_regra():
    base = datetime.fromisoformat("2026-03-01T10:00:37+00:00")
    lista = rajada_marcada.momentos(base, REGRA)
    assert len(lista) == REGRA["limite"] and lista[0] > base and lista == sorted(set(lista))
    garantido = timedelta(minutes=REGRA["janela_minutos"] - REGRA["passo_minutos"])
    assert lista[-1] - lista[0] < garantido


@pytest.mark.parametrize("tipo", rajada_marcada.TIPOS)
def test_com_o_simulador_parado(carteira, tipo):
    admin, simulador = carteira
    with psycopg.connect(admin) as conn:
        (maior,) = conn.execute("SELECT max(criado_em) FROM core.proposta").fetchone()
    clientes, contratos, propostas = _contagens(admin)
    antes = datetime.now().astimezone()
    resultado = rajada_marcada.executar(simulador, tipo)
    linhas = _da_rajada(admin, resultado)
    assert _contagens(admin) == (clientes, contratos, propostas + REGRA["limite"])
    assert len(linhas) == resultado["propostas"] == REGRA["limite"]
    assert {(status, motivo) for _, _, status, motivo, _, _ in linhas} \
        == {("recusada", "suspeita_fraude")}
    assert linhas[0][4] > maior  # nunca atrasada para o job
    distintos = len({linha[0] for linha in linhas}), len({linha[1] for linha in linhas})
    assert distintos == ((1, REGRA["limite"]) if tipo == "cpf" else (REGRA["limite"], 1))
    assert datetime.fromisoformat(resultado["commit_em"]) >= antes


@pytest.mark.parametrize("tipo", rajada_marcada.TIPOS)
def test_o_plano_do_dia_nao_muda(carteira, tipo):
    admin, simulador = carteira
    cfg = config_ao_vivo()
    with psycopg.connect(admin, autocommit=True) as conn:
        dia = dia_corrente(conn)
        dias = (dia, dia + timedelta(days=1))
        antes = [planejar_dia(conn, cfg, d) for d in dias]
        assert all(antes)
        rajada_marcada.executar(simulador, tipo)
        assert [planejar_dia(conn, cfg, d) for d in dias] == antes


def test_a_saida_nao_traz_cpf(carteira, monkeypatch, capsys, tmp_path):
    admin, simulador = carteira
    monkeypatch.setattr("db.conexao.dsn_simulador", lambda: simulador)
    saida = tmp_path / "rajada.json"
    assert rajada_marcada.main(["--saida", str(saida)]) == 0
    capturado = capsys.readouterr()
    resultado = json.loads(saida.read_text(encoding="utf-8"))
    with psycopg.connect(admin) as conn:
        (cpf,) = conn.execute("SELECT cpf FROM core.cliente WHERE cliente_id = %s",
                              (int(resultado["entidade_id"]),)).fetchone()
    assert cpf not in capturado.out + capturado.err + saida.read_text(encoding="utf-8")
    # Arquivo que já existe: recusa sem gravar nada no banco.
    antes = _contagens(admin)
    assert rajada_marcada.main(["--saida", str(saida)]) == 2
    assert _contagens(admin) == antes


def test_com_o_simulador_ligado(carteira):
    """Roda depois dos testes acima: fecha dias neste banco."""
    admin, simulador = carteira
    saida: dict = {}

    def simular():
        try:
            saida["resultado"], saida["eventos"] = rodar_ao_vivo(simulador, 9)
        except BaseException as erro:  # noqa: BLE001  (o teste mostra a falha da thread)
            saida["erro"] = erro

    with psycopg.connect(admin, autocommit=True) as conn:
        dia = dia_corrente(conn)
        linha = threading.Thread(target=simular)
        linha.start()
        limite = time.monotonic() + 30
        while time.monotonic() < limite and not conn.execute(
                "SELECT 1 FROM simulador.progresso WHERE data_referencia >= %s "
                "AND operacoes_aplicadas > 0", (dia,)).fetchone():
            time.sleep(0.05)
        resultados = [rajada_marcada.executar(simulador, tipo) for tipo in rajada_marcada.TIPOS]
        assert linha.is_alive(), "o simulador parou antes da rajada"
        linha.join(60)
        assert "erro" not in saida, saida.get("erro")
        fechados = conn.execute("SELECT count(*) FROM core.calendario_operacional "
                                "WHERE data_referencia >= %s", (dia,)).fetchone()[0]
    assert fechados >= 2
    for resultado in resultados:
        assert len(_da_rajada(admin, resultado)) >= REGRA["limite"]


def test_sem_historico_e_pre_condicao(banco_limpo):
    with pytest.raises(PreCondicao, match="make seed"):
        rajada_marcada.executar(banco_limpo[1], "cpf")


def test_main_sem_env_e_pre_condicao(monkeypatch, tmp_path):
    monkeypatch.setattr("db.conexao.RAIZ", tmp_path)
    for nome in ("PG_HOST", "PG_SIMULADOR_SENHA"):
        monkeypatch.delenv(nome, raising=False)
    assert rajada_marcada.main([]) == 2
