"""Chave de acesso: 401 sem dado em todo endpoint de dados; saúde, métricas e docs sem chave."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api import seguranca
from api.app import criar
from api.config import Config

CHAVE = "chave-de-teste-123"
DADOS = ["/v1/clientes/1/risco", "/v1/contratos/1", "/v1/carteira", "/v1/alertas"]


@pytest.fixture
def cliente():
    # Banco inexistente: o 401 sai antes de qualquer consulta.
    config = Config(dsn="host=127.0.0.1 port=1 dbname=x user=x password=x connect_timeout=1",
                    chaves_sha256=frozenset({seguranca.sha256(CHAVE)}))
    with TestClient(criar(config), raise_server_exceptions=False) as c:
        yield c


@pytest.mark.parametrize("rota", DADOS)
@pytest.mark.parametrize("cabecalhos", [{}, {"X-API-Key": "errada"}, {"X-API-Key": ""}])
def test_sem_chave_ou_errada_da_401_sem_dado(cliente, rota, cabecalhos):
    resposta = cliente.get(rota, headers=cabecalhos)
    assert resposta.status_code == 401
    assert resposta.headers["www-authenticate"] == "ApiKey"
    assert resposta.json() == {"erro": {"codigo": "nao_autorizado",
                                        "mensagem": "chave de acesso ausente ou inválida"}}


def test_com_chave_passa_da_autenticacao(cliente):
    # Com a chave certa a requisição chega ao banco, que está fora: 503, não 401.
    resposta = cliente.get("/v1/carteira", headers={"X-API-Key": CHAVE})
    assert resposta.status_code == 503
    assert resposta.json()["erro"]["codigo"] == "banco_indisponivel"


@pytest.mark.parametrize("rota", ["/health", "/metrics", "/docs", "/openapi.json"])
def test_operacao_sem_chave(cliente, rota):
    resposta = cliente.get(rota)
    assert resposta.status_code in (200, 503)  # /health dá 503 com o banco fora
    assert resposta.status_code != 401


def test_comparacao_pelo_hash_em_tempo_constante(monkeypatch):
    comparacoes: list[tuple[str, str]] = []
    original = seguranca.hmac.compare_digest
    monkeypatch.setattr(seguranca.hmac, "compare_digest",
                        lambda a, b: comparacoes.append((a, b)) or original(a, b))
    hashes = frozenset({seguranca.sha256("a"), seguranca.sha256("b"), seguranca.sha256("c")})
    assert seguranca.chave_valida("b", hashes)
    assert len(comparacoes) == 3  # compara com todos, mesmo depois de achar
    assert all(a == seguranca.sha256("b") for a, _ in comparacoes)
    assert not seguranca.chave_valida("d", hashes)
    assert not seguranca.chave_valida(None, hashes)
    assert not seguranca.chave_valida("a", frozenset())


def test_401_conta_na_metrica_e_o_log_nao_traz_a_chave(cliente, capsys):
    cliente.get("/v1/contratos/7", headers={"X-API-Key": "segredo-errado"})
    metricas = cliente.get("/metrics").text
    assert 'creditpulse_api_requisicoes_total{codigo="401",rota="/v1/contratos/{contrato_id}"}' \
        in metricas
    erros = capsys.readouterr().err
    assert "segredo-errado" not in erros
    assert '"rota": "/v1/contratos/{contrato_id}"' in erros


def test_chaves_invalidas_na_configuracao():
    from api.config import ConfiguracaoInvalida, chaves

    assert chaves(" " + seguranca.sha256("x").upper() + " ,") == {seguranca.sha256("x")}
    with pytest.raises(ConfiguracaoInvalida):
        chaves("nao-e-hash")
