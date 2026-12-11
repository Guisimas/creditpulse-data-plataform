from datetime import UTC, datetime, timedelta

import pytest

from spikes import registro
from spikes.config import V1, V2, V3, iso

BASE = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)


def execucao(minuto: int, metodo: str, sucesso: bool = True, **extra):
    bloco = {
        "inicio": iso(BASE + timedelta(minutes=minuto)),
        "fim": iso(BASE + timedelta(minutes=minuto, seconds=30)),
        "metodo": metodo,
        "sucesso": sucesso,
    }
    if not sucesso:
        bloco |= {"erro": "connection timed out", "classe_erro": "rede"}
    return bloco | extra


def test_serie_aprovada_com_mesmo_metodo(tmp_path):
    registro.anexar_execucao(V1, execucao(0, "python-psycopg"), tmp_path)
    assert registro.carregar(V1, tmp_path)["veredito"] == "aprovado_parcial"
    final = registro.anexar_execucao(V1, execucao(5, "python-psycopg"), tmp_path)
    assert final["veredito"] == "aprovado"
    assert final["metodo_adotado"] == "python-psycopg"
    assert registro.veredito_final(V1, tmp_path) == "aprovado"
    assert [e["numero"] for e in final["execucoes"]] == [1, 2]


def test_falha_no_meio_reinicia_a_contagem(tmp_path):
    registro.anexar_execucao(V1, execucao(0, "python-psycopg"), tmp_path)
    registro.anexar_execucao(V1, execucao(1, "python-psycopg", sucesso=False), tmp_path)
    reg = registro.anexar_execucao(V1, execucao(2, "python-psycopg"), tmp_path)
    assert reg["veredito"] == "aprovado_parcial"
    reg = registro.anexar_execucao(V1, execucao(3, "python-psycopg"), tmp_path)
    assert reg["veredito"] == "aprovado"


def test_troca_de_metodo_reinicia_a_contagem(tmp_path):
    registro.anexar_execucao(V1, execucao(0, "spark-jdbc"), tmp_path)
    reg = registro.anexar_execucao(V1, execucao(1, "python-psycopg"), tmp_path)
    assert reg["veredito"] == "aprovado_parcial"
    assert registro.metodo_em_serie(V1, tmp_path) == "python-psycopg"


def test_execucao_descartada_nao_conta(tmp_path):
    registro.anexar_execucao(V2, execucao(0, "sp+python"), tmp_path)
    cota = execucao(1, "sp+python", sucesso=False, classe_erro="plataforma", descartada=True)
    registro.anexar_execucao(V2, cota, tmp_path)
    reg = registro.anexar_execucao(V2, execucao(2, "sp+python"), tmp_path)
    assert reg["veredito"] == "aprovado"


def test_reprovado_so_depois_de_todos_os_metodos(tmp_path):
    registro.anexar_execucao(V1, execucao(0, "spark-jdbc", sucesso=False), tmp_path)
    assert registro.carregar(V1, tmp_path)["veredito"] == "falhou"
    reg = registro.anexar_execucao(V1, execucao(1, "python-psycopg", sucesso=False), tmp_path)
    assert reg["veredito"] == "reprovado"


def test_aprovado_com_excecao_na_v3(tmp_path):
    registro.anexar_execucao(V3, execucao(0, "debezium-pgoutput", sucesso=False), tmp_path)
    registro.registrar_excecao(V3, "azure_pg_admin", "permission denied", tmp_path)
    reg = registro.carregar(V3, tmp_path)
    concedida = registro.ler_iso(reg["excecoes"][0]["concedida_em"])
    minuto = int((concedida - BASE).total_seconds() // 60) + 1
    registro.anexar_execucao(V3, execucao(minuto, "debezium-pgoutput"), tmp_path)
    reg = registro.anexar_execucao(V3, execucao(minuto + 1, "debezium-pgoutput"), tmp_path)
    assert reg["veredito"] == "aprovado_com_excecao"
    assert registro.revogar_excecoes(V3, tmp_path) == 1
    assert registro.excecoes_ativas(V3, tmp_path) == []


def test_aprovado_com_excecao_rejeitado_fora_da_v3_e_sem_excecoes():
    for verificacao in (V1, V3):
        dados = {"verificacao_id": verificacao, "veredito": "aprovado_com_excecao", "execucoes": []}
        with pytest.raises(registro.RegistroInvalido):
            registro.validar(dados)


def test_falha_sem_erro_ou_classe_rejeitada(tmp_path):
    bloco = execucao(0, "spark-jdbc") | {"sucesso": False}
    with pytest.raises(registro.RegistroInvalido):
        registro.anexar_execucao(V1, bloco, tmp_path)
    bloco |= {"erro": "falhou", "classe_erro": "desconhecida"}
    with pytest.raises(registro.RegistroInvalido):
        registro.anexar_execucao(V1, bloco, tmp_path)


def test_metodo_fora_da_lista_rejeitado(tmp_path):
    with pytest.raises(registro.RegistroInvalido):
        registro.anexar_execucao(V1, execucao(0, "chave-da-conta"), tmp_path)


def test_erro_e_gravado_higienizado(tmp_path):
    bloco = execucao(0, "spark-jdbc", sucesso=False)
    bloco["erro"] = "falha em meuservidor.postgres.database.azure.com com password=abc123"
    reg = registro.anexar_execucao(V1, bloco, tmp_path)
    erro = reg["execucoes"][0]["erro"]
    assert "meuservidor" not in erro and "abc123" not in erro
