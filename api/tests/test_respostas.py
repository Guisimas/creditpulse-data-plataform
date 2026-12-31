"""Cada endpoint contra um Postgres descartável (S001 a S003), validado pelo OpenAPI versionado."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import psycopg
import pytest
from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator

from api import contrato, seguranca
from api.app import criar
from api.config import Config
from db.tests.fixtures import dsn_papel
from db.tests.test_serving import CARTEIRA, POSICAO, TRANSICAO

pytestmark = pytest.mark.lento

CHAVE = "chave-respostas"
CABECALHOS = {"X-API-Key": CHAVE}
DISPOSITIVO = "9fad20ad-1c5e-4a3b-9d11-7e0f3c2b8a61"
AGORA = datetime.now(UTC)
OPENAPI = json.loads(contrato.ARQUIVO.read_text(encoding="utf-8"))


def validar(caminho: str, status: int, corpo) -> None:
    resposta = OPENAPI["paths"][caminho]["get"]["responses"][str(status)]
    esquema = resposta["content"]["application/json"]["schema"]
    Draft202012Validator({**esquema, "components": OPENAPI["components"]}).validate(corpo)


def _inserir(conn, tabela: str, linha: dict) -> None:
    conn.execute(f"INSERT INTO serving.{tabela} ({', '.join(linha)}) "
                 f"VALUES ({', '.join(['%s'] * len(linha))})", list(linha.values()))


def _alerta(conn, segundos: int, **campos) -> str:
    alerta_id = str(uuid.uuid4())
    linha = {"alerta_id": alerta_id, "tipo": "VELOCITY_CHECK", "severidade": "ATENCAO",
             "entidade_tipo": "cpf", "entidade_id": "***.456.789-**",
             "descricao": "6 propostas em 10 min", "metricas": '{"qtd_propostas": "6"}',
             "versao_regra": "velocity-v1", "janela_inicio": AGORA - timedelta(minutes=10),
             "janela_fim": AGORA, "detectado_em": AGORA - timedelta(seconds=segundos)} | campos
    _inserir(conn, "alerta", linha)
    return alerta_id


@pytest.fixture(scope="module")
def cliente(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as admin:
        admin.execute("TRUNCATE serving.posicao_contrato, serving.cliente_features, "
                      "serving.pd_contrato, serving.transicao_faixa, serving.posicao_carteira, "
                      "serving.alerta, serving.resumo_envio")
        for contrato_id, cliente_id, dia in ((1, 10, "2026-03-02"), (2, 10, "2026-03-01"),
                                             (3, 11, "2026-03-02")):
            _inserir(admin, "posicao_contrato", POSICAO | {
                "contrato_id": contrato_id, "cliente_id": cliente_id, "data_referencia": dia})
        for cliente_id in (10, 12):
            _inserir(admin, "cliente_features", {
                "cliente_id": cliente_id, "dias_atraso_max": 34, "qtd_propostas_24h": 1,
                "comprometimento_renda": "0.2814", "saldo_total": "18450.10"})
        for dia, pd in (("2026-03-01", "0.010000"), ("2026-03-02", "0.083120")):
            _inserir(admin, "pd_contrato", {
                "contrato_id": 1, "data_referencia": dia, "pd": pd, "faixa_risco": "medio",
                "versao_modelo": "pd-v1", "escorado_em": AGORA})
        _inserir(admin, "transicao_faixa", TRANSICAO | {"evento_id": str(uuid.uuid4())})
        for modalidade, uf, total, mais90 in (("pessoal", "SP", "3000.00", "200.00"),
                                              ("pessoal", "BA", "1000.00", "100.00"),
                                              ("cartao", "SP", "500.00", "0.00")):
            em_dia = str(Decimal(total) - Decimal(mais90) - Decimal("100.00"))
            _inserir(admin, "posicao_carteira", CARTEIRA | {
                "modalidade": modalidade, "uf": uf, "saldo_total": total, "saldo_em_dia": em_dia,
                "saldo_1_30": "0", "saldo_31_60": "100.00", "saldo_61_90": "0",
                "saldo_mais_90": mais90, "over30_pct": "0", "over90_pct": "0"})
        for i in range(60):
            _alerta(admin, 10 + i)
        _alerta(admin, 1, entidade_tipo="dispositivo", entidade_id=DISPOSITIVO,
                severidade="CRITICO")
        _alerta(admin, 2, tipo="FAIXA_ATRASO", severidade="CRITICO", entidade_tipo="contrato",
                entidade_id="1", janela_inicio=None, janela_fim=None,
                metricas='{"saldo_devedor": "1.00"}', versao_regra="faixa-v1")
        config = Config(dsn=dsn_papel(banco_serving, "api_reader"),
                        chaves_sha256=frozenset({seguranca.sha256(CHAVE)}))
        with TestClient(criar(config)) as c:
            c.admin = admin
            yield c


def _get(cliente, caminho, **params):
    return cliente.get(caminho, params=params, headers=CABECALHOS)


def test_risco_do_cliente(cliente):
    r = _get(cliente, "/v1/clientes/10/risco")
    assert r.status_code == 200
    corpo = r.json()
    validar("/v1/clientes/{cliente_id}/risco", 200, corpo)
    assert corpo["dia_referencia"] == "2026-03-02"
    assert corpo["features"]["comprometimento_renda"] == "0.2814"
    assert corpo["features"]["saldo_total"] == "18450.10"
    assert [c["contrato_id"] for c in corpo["contratos"]] == [1, 2]
    assert corpo["contratos"][0]["saldo_devedor"] == "1000.00"  # texto decimal
    assert corpo["contratos"][0]["pd"]["pd"] == "0.083120"  # a nota mais recente
    assert corpo["contratos"][0]["pd"]["data_referencia"] == "2026-03-02"
    assert corpo["contratos"][1]["pd"] is None


def test_cliente_sem_features_e_cliente_so_com_features(cliente):
    sem = _get(cliente, "/v1/clientes/11/risco").json()
    assert sem["features"] is None and len(sem["contratos"]) == 1
    so = _get(cliente, "/v1/clientes/12/risco").json()
    assert so["contratos"] == [] and so["features"] is not None
    validar("/v1/clientes/{cliente_id}/risco", 200, sem)


def test_404_no_formato_de_erro(cliente):
    for caminho in ("/v1/clientes/999/risco", "/v1/contratos/999"):
        r = _get(cliente, caminho)
        assert r.status_code == 404
        assert r.json()["erro"]["codigo"] == "nao_encontrado"
        validar(caminho.replace("999", "{cliente_id}" if "clientes" in caminho
                                else "{contrato_id}"), 404, r.json())


def test_contrato_com_pd_e_transicoes(cliente):
    r = _get(cliente, "/v1/contratos/1")
    assert r.status_code == 200
    corpo = r.json()
    validar("/v1/contratos/{contrato_id}", 200, corpo)
    assert "lsn" not in corpo
    assert corpo["cliente_id"] == 10
    assert corpo["pd"]["pd"] == "0.083120"
    (transicao,) = corpo["transicoes"]
    assert (transicao["faixa_anterior"], transicao["faixa_nova"]) == ("1_30", "31_60")
    assert transicao["saldo_devedor"] == "900.00"


def test_carteira_total_e_filtros(cliente):
    r = _get(cliente, "/v1/carteira")
    corpo = r.json()
    validar("/v1/carteira", 200, corpo)
    totais = corpo["totais"]
    assert totais["saldo_total"] == "4500.00"
    assert totais["saldo_mais_90"] == "300.00"
    assert totais["over90_pct"] == "0.0667"  # 300 / 4500, recalculado dos saldos
    assert totais["over30_pct"] == "0.1333"  # (300 + 300) / 4500
    assert len(corpo["segmentos"]) == 3
    pessoal = _get(cliente, "/v1/carteira", modalidade="pessoal").json()
    assert pessoal["filtro"] == {"modalidade": "pessoal", "uf": None}
    assert pessoal["totais"]["over90_pct"] == "0.0750"  # 300 / 4000
    sp = _get(cliente, "/v1/carteira", modalidade="pessoal", uf="SP").json()
    assert [s["uf"] for s in sp["segmentos"]] == ["SP"]


def test_carteira_recorte_vazio_da_zeros(cliente):
    r = _get(cliente, "/v1/carteira", modalidade="consignado")
    assert r.status_code == 200
    corpo = r.json()
    validar("/v1/carteira", 200, corpo)
    assert corpo["segmentos"] == []
    assert corpo["totais"]["saldo_total"] == "0.00"
    assert corpo["totais"]["over90_pct"] == "0.0000"
    assert corpo["totais"]["qtd_contratos"] == 0


@pytest.mark.parametrize(("caminho", "params"), [
    ("/v1/carteira", {"modalidade": "imovel"}),
    ("/v1/carteira", {"uf": "sp"}),
    ("/v1/alertas", {"tipo": "OUTRO"}),
    ("/v1/alertas", {"limite": "0"}),
    ("/v1/alertas", {"limite": "201"}),
    ("/v1/alertas", {"desde": "ontem"}),
    ("/v1/alertas", {"desde": "2026-03-02T10:00:00"}),
    ("/v1/alertas", {"cursor": "lixo"}),
    ("/v1/clientes/abc/risco", {}),
])
def test_422_no_formato_de_erro(cliente, caminho, params):
    r = _get(cliente, caminho, **params)
    assert r.status_code == 422
    assert r.json()["erro"]["codigo"] == "parametro_invalido"
    if caminho in OPENAPI["paths"]:
        validar(caminho, 422, r.json())


def test_alertas_mascarados_e_abreviados(cliente):
    r = _get(cliente, "/v1/alertas", limite=5)
    corpo = r.json()
    validar("/v1/alertas", 200, corpo)
    primeiro = corpo["itens"][0]
    assert primeiro["entidade_tipo"] == "dispositivo"
    assert primeiro["entidade"] == "9fad20ad…"
    assert DISPOSITIVO not in r.text
    assert corpo["itens"][2]["entidade"] == "***.456.789-**"
    assert "motivo" not in primeiro and "mensagem_id" not in primeiro
    assert primeiro["metricas"] == {"qtd_propostas": "6"}


def test_alertas_por_tipo_e_severidade(cliente):
    faixa = _get(cliente, "/v1/alertas", tipo="FAIXA_ATRASO").json()["itens"]
    assert [a["tipo"] for a in faixa] == ["FAIXA_ATRASO"]
    criticos = _get(cliente, "/v1/alertas", severidade="CRITICO", limite=200).json()["itens"]
    assert len(criticos) == 2
    ambos = cliente.get("/v1/alertas?tipo=FAIXA_ATRASO&tipo=VELOCITY_CHECK&limite=200",
                        headers=CABECALHOS).json()["itens"]
    assert len(ambos) == 62


def test_paginacao_por_cursor_estavel_com_insercoes(cliente):
    vistos: list[str] = []
    pagina = _get(cliente, "/v1/alertas", limite=25).json()
    vistos += [a["alerta_id"] for a in pagina["itens"]]
    # Alerta novo (mais recente) chega no meio da leitura: não desloca as páginas seguintes.
    _alerta(cliente.admin, 0)
    while pagina["proximo_cursor"]:
        pagina = _get(cliente, "/v1/alertas", limite=25, cursor=pagina["proximo_cursor"]).json()
        vistos += [a["alerta_id"] for a in pagina["itens"]]
    assert len(vistos) == len(set(vistos)) == 62
    detectados = [a["detectado_em"] for a in _get(cliente, "/v1/alertas", limite=200)
                  .json()["itens"]]
    assert detectados == sorted(detectados, reverse=True)


def test_alertas_por_periodo(cliente):
    desde = (AGORA - timedelta(seconds=15)).isoformat()
    itens = _get(cliente, "/v1/alertas", desde=desde, limite=200).json()["itens"]
    assert itens and all(datetime.fromisoformat(a["detectado_em"]) >= AGORA - timedelta(seconds=15)
                         for a in itens)
    vazio = _get(cliente, "/v1/alertas", ate="2020-01-01T00:00:00Z").json()
    assert vazio == {"itens": [], "proximo_cursor": None}


def test_health_e_metricas(cliente):
    r = cliente.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "banco": "ok", "versao": "0.1.0"}
    validar("/health", 200, r.json())
    metricas = cliente.get("/metrics").text
    assert "creditpulse_api_banco_disponivel 1.0" in metricas
    assert 'rota="/v1/contratos/{contrato_id}"' in metricas
    assert 'le="0.1"' in metricas


def test_503_com_o_banco_fora(banco_serving):
    config = Config(dsn="host=127.0.0.1 port=1 dbname=x user=x password=x connect_timeout=1",
                    chaves_sha256=frozenset({seguranca.sha256(CHAVE)}))
    with TestClient(criar(config)) as c:
        r = c.get("/v1/carteira", headers=CABECALHOS)
        assert r.status_code == 503
        validar("/v1/carteira", 503, r.json())
        saude = c.get("/health")
        assert saude.status_code == 503
        assert saude.json()["banco"] == "fora"


def test_pd_do_dia(cliente):
    # Sem nota: `pd` nulo. Com duas notas de datas diferentes: a da maior data de referência,
    # com a versão do modelo e o instante da nota.
    sem_nota = _get(cliente, "/v1/contratos/2").json()
    assert sem_nota["pd"] is None
    pd = _get(cliente, "/v1/contratos/1").json()["pd"]
    assert pd == {"pd": "0.083120", "faixa_risco": "medio", "versao_modelo": "pd-v1",
                  "data_referencia": "2026-03-02", "escorado_em": pd["escorado_em"]}
    assert datetime.fromisoformat(pd["escorado_em"]) == AGORA
    # Nota nova de um dia posterior (como a fase 6 gravará): passa a ser a do dia, sem mudar
    # o formato da resposta.
    _inserir(cliente.admin, "pd_contrato", {
        "contrato_id": 1, "data_referencia": "2026-03-03", "pd": "0.120000",
        "faixa_risco": "alto", "versao_modelo": "pd-v2", "escorado_em": AGORA})
    try:
        novo = _get(cliente, "/v1/contratos/1").json()
        validar("/v1/contratos/{contrato_id}", 200, novo)
        assert (novo["pd"]["pd"], novo["pd"]["versao_modelo"]) == ("0.120000", "pd-v2")
        risco = _get(cliente, "/v1/clientes/10/risco").json()
        assert risco["contratos"][0]["pd"]["data_referencia"] == "2026-03-03"
    finally:
        cliente.admin.execute("DELETE FROM serving.pd_contrato WHERE data_referencia = "
                              "'2026-03-03'")


def test_carga_amostra_ids_do_serving(cliente, banco_serving):
    from api.carga import amostrar_ids

    clientes, contratos, ufs = amostrar_ids(dsn_papel(banco_serving, "api_reader"), 2)
    assert len(clientes) == 2 and set(clientes) <= {10, 11}
    assert len(contratos) == 2 and set(contratos) <= {1, 2, 3}
    assert sorted(ufs) == ["BA", "SP"]


def test_pd_gravada_pela_carga_diaria(cliente, banco_serving):
    """As notas como a carga diária grava (papel `databricks_writer`, versão do Unity Catalog):
    a API devolve a da data mais recente, no mesmo formato, e `pd` nulo para quem não tem nota."""
    from datetime import date

    from analitico import serving as escrita

    versao = "workspace.creditpulse.pd_contrato/3"
    with psycopg.connect(dsn_papel(banco_serving, "databricks_writer")) as writer:
        for execucao_id, dia, pd in (("t-1", date(2026, 3, 4), Decimal("0.041234")),
                                     ("t-2", date(2026, 3, 5), Decimal("0.250000"))):
            inicio = escrita.iniciar(writer, execucao_id)
            escrita.gravar(writer, execucao_id, inicio,
                           {"pd_contrato": [(3, dia, pd, "alto" if pd >= Decimal("0.2")
                                             else "baixo", versao)]},
                           dia, versao, (dia, dia))
    try:
        corpo = _get(cliente, "/v1/contratos/3").json()
        validar("/v1/contratos/{contrato_id}", 200, corpo)
        assert corpo["pd"]["pd"] == "0.250000" and corpo["pd"]["faixa_risco"] == "alto"
        assert (corpo["pd"]["versao_modelo"], corpo["pd"]["data_referencia"]) == (
            versao, "2026-03-05")
        risco = _get(cliente, "/v1/clientes/11/risco").json()
        validar("/v1/clientes/{cliente_id}/risco", 200, risco)
        assert risco["contratos"][0]["pd"]["versao_modelo"] == versao
        assert _get(cliente, "/v1/contratos/2").json()["pd"] is None
    finally:
        cliente.admin.execute("DELETE FROM serving.pd_contrato WHERE contrato_id = 3")
        cliente.admin.execute("DELETE FROM serving.carga_diaria WHERE execucao_id LIKE 't-%'")
