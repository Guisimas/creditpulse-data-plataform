"""Testes de `flink/comparar.py`: igualdade, diferenças, exclusões e o retrato no Postgres."""

from __future__ import annotations

import copy
import json

import psycopg
import pytest

from flink import comparar as cp

COLUNAS = {
    "posicao_contrato": ["contrato_id", "cliente_id", "saldo_devedor"],
    "posicao_carteira": ["modalidade", "uf", "saldo_total"],
    "cliente_features": ["cliente_id", "saldo_total"],
    "transicao_faixa": ["evento_id", "contrato_id", "faixa_nova"],
    "alerta": ["alerta_id", "entidade_id", "descricao"],
}
LINHAS = {
    "posicao_contrato": [["1", "10", "100.00"], ["2", "20", "200.00"]],
    "posicao_carteira": [["pessoal", "SP", "300.00"]],
    "cliente_features": [["10", "100.00"]],
    "transicao_faixa": [["e-1", "1", "1_30"]],
    "alerta": [["a-1", "***.456.789-**", "6 propostas"]],
}


def _retrato(**linhas):
    tabelas = {n: {"colunas": list(COLUNAS[n]), "linhas": copy.deepcopy(linhas.get(n, LINHAS[n]))}
               for n in cp.TABELAS}
    return {"versao": cp.VERSAO, "gerado_em": "2026-12-27T00:00:00+00:00", "tabelas": tabelas}


def test_iguais_mesmo_com_as_linhas_em_outra_ordem():
    outro = _retrato(posicao_contrato=LINHAS["posicao_contrato"][::-1])
    resultado = cp.comparar(_retrato(), outro)
    assert resultado["ok"] is True
    assert all(t["ok"] and not t["exemplos"] for t in resultado["tabelas"].values())


def test_so_em_a_so_em_b_e_diferente():
    outro = _retrato(posicao_contrato=[["2", "20", "200.01"], ["3", "30", "1.00"]])
    resultado = cp.comparar(_retrato(), outro)
    t = resultado["tabelas"]["posicao_contrato"]
    assert resultado["ok"] is False and t["ok"] is False
    assert (t["linhas_a"], t["linhas_b"]) == (2, 2)
    assert (t["so_em_a"], t["so_em_b"], t["diferentes"]) == (1, 1, 1)
    assert t["colunas_diferentes"] == {"saldo_devedor": 1}
    assert t["exemplos"] == [{"caso": "so_em_a", "contrato_id": "1"},
                             {"caso": "so_em_b", "contrato_id": "3"},
                             {"caso": "diferente", "contrato_id": "2"}]
    assert resultado["tabelas"]["alerta"]["ok"] is True


def test_exemplos_ate_20_e_so_com_a_chave():
    muitos = [[f"a-{i:03d}", "***.456.789-**", "x"] for i in range(50)]
    resultado = cp.comparar(_retrato(), _retrato(alerta=muitos))
    t = resultado["tabelas"]["alerta"]
    assert t["so_em_b"] == 50 and len(t["exemplos"]) == 20
    assert all(set(e) == {"caso", "alerta_id"} for e in t["exemplos"])
    assert "456.789" not in json.dumps(resultado)


def test_exclusoes_exatas():
    assert {n: (t.chave, set(t.fora)) for n, t in cp.TABELAS.items()} == {
        "posicao_contrato": (("contrato_id",), {"atualizado_em"}),
        "posicao_carteira": (("modalidade", "uf"), {"atualizado_em"}),
        "cliente_features": (("cliente_id",), {"atualizado_em"}),
        "transicao_faixa": (("evento_id",), {"processado_em", "gravado_em"}),
        "alerta": (("alerta_id",), {"gravado_em", "status_envio", "enviado_em", "mensagem_id",
                                    "resumo_id", "reservado_em", "tentativas", "motivo"}),
    }


def test_retratos_incompativeis_sao_recusados():
    outro = _retrato()
    outro["tabelas"]["alerta"]["colunas"][2] = "outra"
    with pytest.raises(cp.RetratoInvalido, match="colunas"):
        cp.comparar(_retrato(), outro)
    with pytest.raises(cp.RetratoInvalido, match="formato"):
        cp.comparar(_retrato(), {"versao": 0})
    with pytest.raises(cp.RetratoInvalido, match="repetida"):
        cp.comparar(_retrato(), _retrato(cliente_features=[["10", "1"], ["10", "2"]]))


def test_comando_comparar(tmp_path, capsys):
    a, b, saida = tmp_path / "a.json", tmp_path / "b.json", tmp_path / "r.json"
    a.write_text(json.dumps(_retrato()), encoding="utf-8")
    b.write_text(json.dumps(_retrato(cliente_features=[])), encoding="utf-8")
    assert cp.main(["comparar", "--a", str(a), "--b", str(a)]) == 0
    assert cp.main(["comparar", "--a", str(a), "--b", str(b), "--saida", str(saida)]) == 1
    assert json.loads(saida.read_text(encoding="utf-8"))["ok"] is False
    assert cp.main(["comparar", "--a", str(a), "--b", str(b), "--saida", str(saida)]) == 2
    assert cp.main(["comparar", "--a", str(a), "--b", str(tmp_path / "nao-existe")]) == 2
    capsys.readouterr()


def test_retrato_no_postgres_ignora_so_as_colunas_de_fora(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as conn:
        conn.execute("INSERT INTO serving.cliente_features (cliente_id, dias_atraso_max, "
                     "qtd_propostas_24h, comprometimento_renda, saldo_total) "
                     "VALUES (990001, 0, 1, 0.1, 10)")
        conn.execute("INSERT INTO serving.alerta (alerta_id, tipo, severidade, entidade_tipo, "
                     "entidade_id, descricao, metricas, versao_regra, detectado_em) VALUES "
                     "('00000000-0000-0000-0000-0000000000aa', 'CONCENTRACAO', 'ATENCAO', "
                     "'segmento', 'BA/pessoal', 'x', '{\"b\": 1, \"a\": 2}', 'v1', now())")
        antes = cp.retrato(banco_serving)
        for nome, tabela in cp.TABELAS.items():
            existentes = {c for (c,) in conn.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = "
                "'serving' AND table_name = %s", (nome,))}
            assert tabela.fora <= existentes, nome  # exclusão com nome errado não passa
            assert set(antes["tabelas"][nome]["colunas"]) == existentes - tabela.fora
        conn.execute("UPDATE serving.alerta SET status_envio = 'enviado', enviado_em = now(), "
                     "mensagem_id = '1', tentativas = 1")
        conn.execute("UPDATE serving.cliente_features SET saldo_total = 10")  # só o gatilho
        assert cp.comparar(antes, cp.retrato(banco_serving))["ok"] is True
        conn.execute("UPDATE serving.cliente_features SET saldo_total = 11")
        resultado = cp.comparar(antes, cp.retrato(banco_serving))
    t = resultado["tabelas"]["cliente_features"]
    assert t["colunas_diferentes"] == {"saldo_total": 1} and resultado["ok"] is False
