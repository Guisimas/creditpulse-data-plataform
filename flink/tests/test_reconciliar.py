"""Testes de `flink/reconciliar.py`: comparação exata, JSON, saídas e estabilização."""

from __future__ import annotations

import json
from decimal import Decimal

import pytest

from flink import reconciliar as r


def _relatorio(oltp, serving, st_oltp=None, st_serving=None, dup=None):
    return {
        "sessao": "s1",
        "por_modalidade": r.comparar_modalidades(oltp, serving),
        "por_status": r.comparar_status(st_oltp or {"ativo": 2}, st_serving or {"ativo": 2}),
        "duplicidades": dup or {"posicao_contrato": 0, "transicao_faixa": 0, "alerta": 0},
    }


def test_comparacao_exata_em_decimal(tmp_path, capsys):
    oltp = {"pessoal": (2, Decimal("1000.10"))}
    serving = {"pessoal": (2, Decimal("1000.10"))}
    saida = tmp_path / "r.json"
    assert r.concluir(_relatorio(oltp, serving), saida) == 0
    dados = json.loads(saida.read_text(encoding="utf-8"))
    assert dados["ok"] is True
    assert dados["por_modalidade"]["pessoal"] == {
        "qtd_oltp": 2, "qtd_serving": 2, "saldo_oltp": "1000.10", "saldo_serving": "1000.10",
        "diferenca_qtd": 0, "diferenca_saldo": "0.00"}
    assert set(dados["por_modalidade"]) == {"consignado", "pessoal", "cartao"}


def test_um_centavo_de_diferenca_sai_com_1(capsys):
    oltp = {"pessoal": (2, Decimal("1000.10"))}
    serving = {"pessoal": (2, Decimal("1000.11"))}
    assert r.concluir(_relatorio(oltp, serving), None) == 1
    eventos = [json.loads(linha) for linha in capsys.readouterr().err.splitlines()]
    diferenca = next(e for e in eventos if e["evento"] == "diferenca_encontrada")
    assert diferenca["modalidade"] == "pessoal" and diferenca["campo"] == "saldo"


def test_status_e_duplicidade_sao_diferencas():
    rel = _relatorio({}, {}, {"ativo": 2, "liquidado": 1}, {"ativo": 2},
                     {"posicao_contrato": 0, "transicao_faixa": 0, "alerta": 3})
    campos = {(d.get("status") or d.get("tabela"), d["campo"]) for d in r.diferencas(rel)}
    assert campos == {("liquidado", "qtd"), ("alerta", "duplicidade")}


def test_simulador_ligado_sai_com_2(monkeypatch):
    from connect import reconciliar as rc

    def ligado(_dsn, _espera):
        raise rc.SimuladorLigado("o banco mudou")

    monkeypatch.setattr(rc, "conferir_simulador_parado", ligado)
    monkeypatch.setattr("db.conexao.dsn_debezium", lambda: "x")
    monkeypatch.setattr("db.conexao.dsn_admin_serving", lambda: "y")
    assert r.main([]) == 2


class _Relogio:
    def __init__(self):
        self.t = 0.0

    def agora(self):
        return self.t

    def dormir(self, s):
        self.t += s


def test_estabiliza_so_com_atraso_zero_por_30_s():
    relogio = _Relogio()
    atrasos = iter([{"flink-validador": 5}] + [{"flink-validador": 0}] * 3
                   + [{"flink-validador": 1}] + [{"flink-validador": 0}] * 20)
    espera = r.esperar_estavel(lambda: next(atrasos), relogio=relogio.agora,
                               dormir=relogio.dormir, passo_s=5)
    # zera em 5, volta a ter atraso em 20, zera de novo em 25 e fica 30 s: termina em 55
    assert espera == 55


def test_estabilizacao_tem_limite():
    relogio = _Relogio()
    with pytest.raises(TimeoutError):
        r.esperar_estavel(lambda: {"flink-posicao": 10}, maximo_s=60, relogio=relogio.agora,
                          dormir=relogio.dormir)


def test_grupo_sem_informacao_nao_conta_como_estavel():
    relogio = _Relogio()
    with pytest.raises(TimeoutError):
        r.esperar_estavel(lambda: {"flink-posicao": None}, maximo_s=60, relogio=relogio.agora,
                          dormir=relogio.dormir)


# ------------------------------------------------------------------ parte 4: arquivo


def _parquet(raiz, tabela, dia, sessao, n):
    import pyarrow as pa
    import pyarrow.parquet as pq

    pasta = raiz / "historico" / "cdc" / tabela / f"data={dia}"
    pasta.mkdir(parents=True, exist_ok=True)
    indice = len(list(pasta.glob("*.parquet")))
    pq.write_table(pa.table({"lsn": list(range(n)), "sessao_id": [sessao] * n}),
                   pasta / f"part-{indice}.parquet", compression="snappy")
    (pasta / "_SUCCESS").write_text("", encoding="utf-8")


def test_arquivo_contado_por_tabela_e_filtrado_pela_sessao(tmp_path):
    from flink import arquivo

    _parquet(tmp_path, "contrato", "2026-03-01", "2026-12-13T10:00:00Z", 5)
    _parquet(tmp_path, "contrato", "2026-03-02", "2026-12-13T10:00:00Z", 3)
    _parquet(tmp_path, "contrato", "2026-03-02", "2026-12-12T08:00:00Z", 7)  # sessão anterior
    _parquet(tmp_path, "parcela", "2026-03-01", "2026-12-13T10:00:00Z", 4)
    linhas = arquivo.contar_local(tmp_path, {"2026-12-13T10:00:00Z"})
    assert linhas["contrato"] == 8
    assert linhas["parcela"] == 4
    assert linhas["cliente"] == 0
    assert set(linhas) == set(arquivo.TABELAS)


def test_arquivo_comparado_com_mensagens_validas_dos_topicos(tmp_path):
    from flink import arquivo

    mensagens = arquivo.contar_mensagens({
        "valido.core.contrato": [b"a"] * 8 + [None],  # tombstone não vai ao arquivo
        "valido.core.parcela": [b"b"] * 5,
    })
    assert mensagens["contrato"] == 8
    linhas = {t: 0 for t in arquivo.TABELAS} | {"contrato": 8, "parcela": 4}
    comparado = arquivo.comparar(linhas, mensagens)
    assert comparado["contrato"] == {"linhas": 8, "mensagens": 8, "diferenca": 0}
    assert comparado["parcela"] == {"linhas": 4, "mensagens": 5, "diferenca": -1}
    relatorio = {"sessao": "s1", "arquivo": comparado}
    achadas = r.diferencas(relatorio)
    assert achadas == [{"tabela": "parcela", "campo": "arquivo", "oltp": 5, "serving": 4}]
    assert r.concluir(relatorio, tmp_path / "arq.json") == 1


def test_sessoes_do_arquivo_sao_as_iniciadas_depois_do_corte():
    from flink import arquivo

    achadas = ["2026-12-12T08:00:00Z", "2026-12-13T10:00:00Z", "2026-12-13T11:30:00Z"]
    assert arquivo.sessoes_desde(achadas, "2026-12-13T09:00:00Z") == {
        "2026-12-13T10:00:00Z", "2026-12-13T11:30:00Z"}
    assert arquivo.sessoes_desde(achadas, None) == {"2026-12-13T11:30:00Z"}


def test_resumo_soma_as_diferencas_e_separa_as_repetidas():
    relatorio = {
        "por_modalidade": r.comparar_modalidades(
            {"pessoal": (10, Decimal("100.00")), "cartao": (5, Decimal("50.00"))},
            {"pessoal": (8, Decimal("100.00")), "cartao": (5, Decimal("49.00"))}),
        "por_status": {}, "duplicidades": {"alerta": 3, "transicao_faixa": 0}}
    assert r.resumir(relatorio) == {"perdidos": 3, "duplicados": 3}


def test_resumo_vai_para_o_estado_com_a_sessao(tmp_path, monkeypatch):
    from flink import sessao

    monkeypatch.setenv("MONITOR_ESTADO", str(tmp_path / "estado"))
    monkeypatch.setattr(sessao, "id_atual", lambda: "cluster-a")
    r.gravar_resumo({"momento": "2026-12-28T10:00:00+00:00", "por_modalidade": {},
                       "por_status": {}, "duplicidades": {"alerta": 0}})
    assert sessao.ler_estado("reconciliacao") == {
        "momento": "2026-12-28T10:00:00+00:00", "sessao": "cluster-a", "perdidos": 0,
        "duplicados": 0, "ok": True}


def test_broker_fora_nao_derruba_a_reconciliacao(tmp_path, monkeypatch):
    from flink import sessao

    monkeypatch.setenv("MONITOR_ESTADO", str(tmp_path))

    def falha():
        raise RuntimeError("sem broker")

    monkeypatch.setattr(sessao, "id_atual", falha)
    r.gravar_resumo({"momento": "x", "duplicidades": {}})
    assert sessao.ler_estado("reconciliacao") is None
