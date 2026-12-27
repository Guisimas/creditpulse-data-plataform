"""Reenvio por comando: o que é republicado, com quais opções, e que nada é gravado no banco."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime

import psycopg
import pytest
from psycopg.rows import dict_row

from alert_relay import reenviar
from db.tests.test_serving import ALERTA


@pytest.fixture
def admin(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as conn:
        conn.execute("TRUNCATE serving.alerta, serving.resumo_envio")
        yield conn


def _alerta(admin, status="falhou", motivo="http_500", **campos) -> str:
    alerta_id = str(uuid.uuid4())
    linha = dict(ALERTA) | {"alerta_id": alerta_id, "status_envio": status} | campos
    if status == "falhou":
        linha["motivo"] = motivo
    if status == "enviado":
        linha |= {"enviado_em": datetime.now(UTC), "mensagem_id": "9"}
    admin.execute(f"INSERT INTO serving.alerta ({', '.join(linha)}) "
                  f"VALUES ({', '.join(['%s'] * len(linha))})", list(linha.values()))
    return alerta_id


def _faixa(admin, dia: str, **campos) -> str:
    return _alerta(admin, tipo="FAIXA_ATRASO", severidade="CRITICO", entidade_tipo="contrato",
                   entidade_id="1", versao_regra="faixa-v1", janela_inicio=None, janela_fim=None,
                   metricas=json.dumps({"data_referencia": dia, "saldo_devedor": "1.00"}),
                   **campos)


def _rodar(banco_serving, *argv):
    enviados: list[dict] = []

    def conectar():
        return psycopg.connect(banco_serving, row_factory=dict_row)

    codigo = reenviar.main(list(argv), conectar=conectar, enviar=enviados.extend)
    return codigo, enviados


def _contagem(admin) -> list[tuple]:
    return admin.execute("SELECT alerta_id, status_envio, motivo, tentativas FROM serving.alerta "
                         "ORDER BY alerta_id").fetchall()


def test_republica_os_falhou_sem_os_incertos(admin, banco_serving):
    individual = _alerta(admin)
    _alerta(admin, motivo="envio_incerto")
    _alerta(admin, status="enviado")
    _alerta(admin, status="pendente")
    faixas = [_faixa(admin, "2026-03-02"), _faixa(admin, "2026-03-02"),
              _faixa(admin, "2026-03-03")]
    antes = _contagem(admin)
    codigo, enviados = _rodar(banco_serving)
    assert codigo == 0
    alertas = [e for e in enviados if e["type"] == "br.creditpulse.alerta.v1"]
    resumos = [e for e in enviados if e["type"] == "br.creditpulse.alerta.resumo.v1"]
    assert [e["data"]["alerta_id"] for e in alertas] == [individual]
    assert all(e["data"]["reenvio"] is True for e in enviados)
    assert all("incluir_incertos" not in e["data"] for e in enviados)
    assert [(r["data"]["data_referencia"], sorted(r["data"]["alerta_ids"])) for r in resumos] == [
        ("2026-03-02", sorted(faixas[:2])), ("2026-03-03", [faixas[2]])]
    assert _contagem(admin) == antes  # nunca grava no banco


def test_incluir_incertos(admin, banco_serving):
    incerto = _alerta(admin, motivo="envio_incerto")
    codigo, enviados = _rodar(banco_serving, "--incluir-incertos")
    assert codigo == 0
    (evento,) = enviados
    assert evento["data"] | {} == {"alerta_id": incerto, "tipo": "VELOCITY_CHECK",
                                   "reenvio": True, "incluir_incertos": True}


def test_por_id(admin, banco_serving):
    alvo = _alerta(admin)
    _alerta(admin)
    _, enviados = _rodar(banco_serving, "--alerta", alvo)
    assert [e["id"] for e in enviados] == [alvo]


def test_por_id_de_um_enviado_nao_publica_sem_forcar(admin, banco_serving):
    enviado = _alerta(admin, status="enviado")
    assert _rodar(banco_serving, "--alerta", enviado) == (0, [])


def test_forcar_teste_publica_um_enviado(admin, banco_serving, capsys):
    enviado = _alerta(admin, status="enviado")
    codigo, enviados = _rodar(banco_serving, "--alerta", enviado, "--forcar-teste")
    assert codigo == 0
    assert [e["data"]["alerta_id"] for e in enviados] == [enviado]
    logs = [json.loads(x) for x in capsys.readouterr().err.splitlines() if x]
    assert "reenvio_teste" in [x["evento"] for x in logs]


def test_forcar_teste_exige_alerta(admin, banco_serving):
    _alerta(admin)
    assert _rodar(banco_serving, "--forcar-teste") == (2, [])


def test_alerta_inexistente(admin, banco_serving):
    assert _rodar(banco_serving, "--alerta", str(uuid.uuid4())) == (2, [])


def test_resumo_de_reenvio_tem_no_maximo_500(admin, banco_serving):
    linhas = [{"alerta_id": str(uuid.uuid4()), "tipo": "FAIXA_ATRASO",
               "metricas": {"data_referencia": "2026-03-02"},
               "detectado_em": datetime(2026, 3, 2, tzinfo=UTC)} for _ in range(1001)]
    eventos = reenviar.montar(linhas)
    assert [len(e.alerta_ids) for e in eventos] == [500, 500, 1]


def test_sem_event_grid_configurado(monkeypatch, tmp_path):
    for nome in reenviar.OBRIGATORIAS:
        monkeypatch.delenv(nome, raising=False)
    monkeypatch.setattr("db.conexao.RAIZ", tmp_path)
    assert reenviar.main([], conectar=lambda: None) == 2
