"""Medição do tempo de entrega: origem por tipo, percentis, duplicidade e invariante."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

from alert_relay import entrega

T0 = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)
CPF = "123.456.789-09"


def _t(segundos: float) -> datetime:
    return T0 + timedelta(seconds=segundos)


CLIENTES = [{"cliente_id": 1, "cpf": CPF, "uf": "SP", "op": "c"},
            {"cliente_id": 2, "cpf": "98765432100", "uf": "BA", "op": "c"}]
PROPOSTAS = [
    {"cliente_id": 1, "dispositivo_id": "dev-a", "op": "c", "criado_em": _t(-500),
     "commit_em": _t(-499)},
    {"cliente_id": 1, "dispositivo_id": "dev-a", "op": "c", "criado_em": _t(-10),
     "commit_em": _t(-9)},
    {"cliente_id": 2, "dispositivo_id": "dev-b", "op": "c", "criado_em": _t(-5),
     "commit_em": _t(-4)},
    {"cliente_id": 1, "dispositivo_id": "dev-a", "op": "u", "criado_em": _t(-1),
     "commit_em": _t(0)},
]
CONTRATOS = [
    {"cliente_id": 1, "produto_id": 2, "op": "c", "data_contratacao": date(2026, 3, 1),
     "commit_em": _t(-20)},
    {"cliente_id": 1, "produto_id": 2, "op": "c", "data_contratacao": date(2026, 3, 2),
     "commit_em": _t(-1)},
    {"cliente_id": 2, "produto_id": 2, "op": "c", "data_contratacao": date(2026, 3, 1),
     "commit_em": _t(-3)},
]
PRODUTOS = {1: "consignado", 2: "pessoal"}


def _origens() -> entrega.Origens:
    return entrega.Origens(PROPOSTAS, CONTRATOS, CLIENTES, PRODUTOS)


def _alerta(tipo: str, **campos) -> dict:
    return {"alerta_id": f"a-{tipo}-{len(campos)}", "tipo": tipo, "entidade_tipo": "cpf",
            "entidade_id": "***.456.789-**", "metricas": {}, "janela_inicio": _t(-600),
            "janela_fim": _t(-1), "detectado_em": _t(-1), "gravado_em": _t(-1),
            "status_envio": "enviado",
            "enviado_em": _t(3), "mensagem_id": None, "resumo_id": None, "motivo": None} | campos


def test_mascara_igual_a_do_processamento():
    assert entrega.mascarar_cpf(CPF) == "***.456.789-**"
    assert entrega.mascarar_cpf("123") == "***.***.***-**"
    assert entrega.mascarar_cpf(None) is None


def test_origem_do_velocity_por_cpf_e_por_dispositivo():
    origens = _origens()
    assert origens.velocity(_alerta("VELOCITY_CHECK")) == _t(-9)  # só propostas criadas
    por_dispositivo = _alerta("VELOCITY_CHECK", entidade_tipo="dispositivo", entidade_id="dev-b")
    assert origens.velocity(por_dispositivo) == _t(-4)
    fora = _alerta("VELOCITY_CHECK", janela_inicio=_t(-100), janela_fim=_t(-50))
    assert origens.velocity(fora) is None


def test_origem_da_concentracao_por_segmento():
    origens = _origens()
    alerta = _alerta("CONCENTRACAO", entidade_tipo="segmento", entidade_id="SP/pessoal",
                     janela_fim=datetime(2026, 3, 2, tzinfo=UTC))
    assert origens.concentracao(alerta) == _t(-20)  # contratos antes do fim da janela
    assert origens.concentracao(alerta | {"entidade_id": "BA/pessoal"}) == _t(-3)


def _resultado(alertas, resumos=()):
    return entrega.calcular(alertas, list(resumos), _origens())


def test_tempos_percentis_e_resumo():
    alertas = [
        _alerta("VELOCITY_CHECK", alerta_id="v1", mensagem_id="m1", enviado_em=_t(1)),
        _alerta("VELOCITY_CHECK", alerta_id="v2", mensagem_id="m2", enviado_em=_t(11)),
        _alerta("FAIXA_ATRASO", alerta_id="f1", resumo_id="r1", detectado_em=_t(0),
                gravado_em=_t(1), metricas={"data_referencia": "2026-03-02"}),
        _alerta("FAIXA_ATRASO", alerta_id="f2", resumo_id="r1", detectado_em=_t(5),
                gravado_em=_t(6), metricas={"data_referencia": "2026-03-02"}),
    ]
    resumos = [{"resumo_id": "r1", "data_referencia": date(2026, 3, 2), "complemento": 0,
                "qtd_contratos": 2, "status_envio": "enviado", "enviado_em": _t(7),
                "mensagem_id": "m3"}]
    r = _resultado(alertas, resumos)
    # Envio: desde o alerta gravado. Ponta a ponta: desde o commit de origem.
    assert r["por_tipo"]["VELOCITY_CHECK"] == {
        "qtd": 2, "envio": {"p50_s": 2.0, "p95_s": 12.0, "max_s": 12.0},
        "ponta_a_ponta": {"qtd": 2, "p50_s": 10.0, "p95_s": 20.0, "max_s": 20.0}}
    faixa = r["por_tipo"]["FAIXA_ATRASO"]
    assert faixa["envio"]["max_s"] == 1.0  # do maior gravado_em do resumo
    assert faixa["ponta_a_ponta"]["max_s"] == 2.0  # do maior detectado_em
    assert r["mensagens_duplicadas"] == []
    assert r["invariante_resumos"]["ok"]
    assert r["ok"]


def test_envio_acima_de_30_s_reprova():
    r = _resultado([_alerta("VELOCITY_CHECK", alerta_id="v1", mensagem_id="m1",
                            enviado_em=_t(40))])
    assert r["acima_da_meta"] == [{"alerta_id": "v1", "tipo": "VELOCITY_CHECK",
                                   "segundos": 41.0}]
    assert not r["ok"]


def test_ponta_a_ponta_acima_de_30_s_fica_registrada_sem_reprovar():
    # O alerta chegou ao serving 25 s depois do commit e saiu 6 s depois: envio dentro da meta.
    r = _resultado([_alerta("VELOCITY_CHECK", alerta_id="v1", mensagem_id="m1",
                            gravado_em=_t(16), enviado_em=_t(22))])
    assert r["acima_da_meta"] == []
    assert r["ponta_a_ponta_acima_de_30_s"] == [{"alerta_id": "v1", "tipo": "VELOCITY_CHECK",
                                                 "segundos": 31.0}]
    assert r["ok"]


def test_sem_origem_fica_registrado_sem_reprovar():
    fora = _alerta("VELOCITY_CHECK", alerta_id="v1", mensagem_id="m1",
                   janela_inicio=_t(-100), janela_fim=_t(-50))
    r = _resultado([fora])
    assert r["sem_origem"] == ["v1"]
    assert r["por_tipo"]["VELOCITY_CHECK"]["ponta_a_ponta"]["qtd"] == 0
    assert r["ok"]


def test_mensagem_repetida_reprova():
    r = _resultado([_alerta("VELOCITY_CHECK", alerta_id="v1", mensagem_id="m1"),
                    _alerta("VELOCITY_CHECK", alerta_id="v2", mensagem_id="m1")])
    assert r["mensagens_duplicadas"] == ["m1"]
    assert not r["ok"]


def test_invariante_dos_resumos():
    alertas = [_alerta("FAIXA_ATRASO", alerta_id=f"f{i}", resumo_id="r1",
                       metricas={"data_referencia": "2026-03-02"}) for i in range(3)]
    resumos = [{"resumo_id": "r1", "data_referencia": date(2026, 3, 2), "complemento": 0,
                "qtd_contratos": 2, "status_envio": "enviado", "enviado_em": _t(7),
                "mensagem_id": "m3"}]
    r = _resultado(alertas, resumos)
    assert r["invariante_resumos"] == {"ok": False, "divergencias": [
        {"data_referencia": "2026-03-02", "soma_resumos": 2, "alertas": 3}]}
    assert not r["ok"]


def test_pendente_e_incerto_reprovam():
    assert not _resultado([_alerta("VELOCITY_CHECK", status_envio="pendente")])["ok"]
    r = _resultado([_alerta("VELOCITY_CHECK", status_envio="falhou", motivo="envio_incerto")])
    assert r["motivos_falha"] == {"envio_incerto": 1}
    assert not r["ok"]


def test_percentil():
    assert entrega.percentil([], 95) is None
    assert entrega.percentil([5.0], 95) == 5.0
    assert entrega.percentil(list(map(float, range(1, 101))), 95) == 95.0


def test_evidencia_antiga_nao_e_sobrescrita(tmp_path):
    destino = tmp_path / "alertas-entrega.json"
    assert entrega.caminho_livre(destino) == destino
    destino.write_text("{}")
    novo = entrega.caminho_livre(destino, datetime(2026, 12, 25, 10, 0, 0, tzinfo=UTC))
    assert novo.name == "alertas-entrega-20261225T100000.json"


def test_produtos_do_processamento():
    produtos = entrega.ler_produtos()
    assert produtos[1] == "consignado" and produtos[2] == "pessoal"


def test_saida_sem_cpf():
    import json

    r = _resultado([_alerta("VELOCITY_CHECK", mensagem_id="m1")])
    assert CPF not in json.dumps(r, default=str)
