"""Testes de `flink/pagamento_isolado.py`: silêncio exigido, critério de 60 s e diagnóstico."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta

import pytest

from flink import operar
from flink import pagamento_isolado as pi

COMMIT = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)


def _em(segundos: float) -> datetime:
    return COMMIT + timedelta(seconds=segundos)


def test_silencio_de_vinte_minutos():
    parado = pi.conferir_silencio(COMMIT, {"a": _em(-1200), "b": _em(-5000), "vazia": None})
    assert parado == {"a": 1200.0, "b": 5000.0}


@pytest.mark.parametrize("marcos, trecho", [
    ({"core.contrato": _em(-3), "serving.alerta": _em(-9000)}, "core.contrato"),
    ({"core.contrato": _em(-9000), "serving.alerta": _em(-1199)}, "serving.alerta"),
    ({"core.contrato": _em(-9000), "job espelho": _em(-60)}, "job espelho"),
    ({"core.contrato": None}, "não há dados"),
])
def test_recusa_com_trafego_recente(marcos, trecho):
    with pytest.raises(operar.PreCondicao, match=trecho):
        pi.conferir_silencio(COMMIT, marcos)


def test_recusa_sai_com_dois_e_nao_grava(monkeypatch, tmp_path):
    def recusar(contrato, maximo_s):
        pi.conferir_silencio(COMMIT, {"core.contrato": _em(-3)})

    monkeypatch.setattr(pi, "executar", recusar)
    saida = tmp_path / "p.json"
    assert pi.main(["--saida", str(saida)]) == 2
    assert not saida.exists()


def test_faixa_e_a_mesma_dos_jobs():
    esperado = {0: "em_dia", 1: "1_30", 30: "1_30", 31: "31_60", 60: "31_60", 61: "61_90",
                90: "61_90", 91: "mais_90"}
    assert {d: pi.faixa(d) for d in esperado} == esperado


@pytest.mark.parametrize("vencida, proxima, serve", [
    (50, 20, True),     # 31_60 → 1_30
    (45, 15, False),    # o simulador ainda pode pagar esta parcela
    (160, 130, False),  # continua em mais_90: o espelho não receberia nada
])
def test_contrato_escolhido_muda_de_faixa(vencida, proxima, serve):
    dia = date(2026, 6, 30)
    assert pi.muda_de_faixa(dia, dia - timedelta(days=vencida), dia - timedelta(days=proxima),
                            45) is serve


def test_criterio_ate_sessenta_segundos():
    chegadas = {"posicao": _em(4), "carteira": _em(7.5), "espelho": _em(60)}
    resultado = pi.avaliar(COMMIT, chegadas)
    assert resultado["ok"] and resultado["demora_s"] == {"posicao": 4, "carteira": 7.5,
                                                         "espelho": 60}


@pytest.mark.parametrize("job, quando, trecho", [
    ("espelho", _em(60.1), "acima de 60"),
    ("posicao", None, "não chegou a serving.posicao_contrato"),
])
def test_um_job_atrasado_reprova(job, quando, trecho):
    chegadas = dict.fromkeys(pi.JOBS, _em(5)) | {job: quando}
    resultado = pi.avaliar(COMMIT, chegadas)
    assert not resultado["ok"]
    assert len(resultado["motivos"]) == 1 and trecho in resultado["motivos"][0]


class Relogio:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def dormir(self, s):
        self.t += s


def test_acompanha_ate_a_ultima_tabela():
    r = Relogio()
    chegadas, amostras = pi.acompanhar(
        lambda: {"posicao": _em(5) if r.t >= 5 else None,
                 "carteira": _em(10) if r.t >= 10 else None,
                 "espelho": _em(70) if r.t >= 70 else None},
        lambda: {"em": r.t}, 1500, r, r.dormir)
    assert chegadas == {"posicao": _em(5), "carteira": _em(10), "espelho": _em(70)}
    assert [a["em"] for a in amostras] == [0, 30, 60, 70]


def test_para_no_prazo_com_o_que_chegou():
    r = Relogio()
    chegadas, _ = pi.acompanhar(lambda: {"posicao": _em(5)}, dict, 100, r, r.dormir)
    assert chegadas == {"posicao": _em(5), "carteira": None, "espelho": None}
    assert r.t == 100


PROC = """\
  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0B00007F:8D5F 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 1 1
   1: 040012AC:C350 0A0B0C0D:1538 01 000001F4:00000000 01:00000A00 00000007  9999        0 2 2
  sl  local_address                         remote_address                        st tx_queue
   0: 0000000000000000FFFF0000040012AC:C351 0000000000000000FFFF00000D0C0B0A:1538 06 \
00000000:00000000 00:00000000 00000000  9999        0 3 2
   1: 0000000000000000FFFF0000040012AC:C352 0000000000000000FFFF00000D0C0B0A:2384 01 \
00000000:00000000 00:00000000 00000000  9999        0 4 2
"""


def test_conexoes_com_o_banco_sem_endereco():
    assert pi.ler_sockets(PROC) == [
        {"porta_local": 50000, "estabelecida": True, "bytes_sem_confirmacao": 500,
         "retransmissoes": 7},
        {"porta_local": 50001, "estabelecida": False, "bytes_sem_confirmacao": 0,
         "retransmissoes": 0},
    ]


def test_erros_de_gravacao_sem_segredo(monkeypatch):
    monkeypatch.setenv("PG_HOST", "banco-secreto.exemplo.com")
    linhas = [
        {"@timestamp": "t1", "log.level": "INFO", "message": "JDBC aberto"},
        {"@timestamp": "t2", "log.level": "ERROR", "message": "JDBC executeBatch error, retry 0",
         "error.message": "An I/O error occurred while sending to banco-secreto.exemplo.com"},
        {"@timestamp": "t3", "log.level": "WARN", "message": "outro aviso"},
    ]
    texto = "não é JSON\n" + "\n".join(f"taskmanager-1  | {json.dumps(x)}" for x in linhas)
    (erro,) = pi.erros_de_gravacao(texto)
    assert erro["em"] == "t2" and "I/O error" in erro["causa"]
    assert "banco-secreto" not in json.dumps(erro)


def test_relatorio_nao_sobrescreve(monkeypatch, tmp_path, capsys):
    dados = {"commit_em": COMMIT.isoformat(), "topicos_em": {"valido.core.parcela": "t"},
             "serving_em": {}, **pi.avaliar(COMMIT, dict.fromkeys(pi.JOBS, _em(900)))}
    monkeypatch.setattr(pi, "executar", lambda contrato, maximo_s: dados)
    saida = tmp_path / "p.json"
    assert pi.main(["--saida", str(saida)]) == 1  # lento demais: guarda a evidência e reprova
    assert json.loads(saida.read_text(encoding="utf-8")) == dados
    assert pi.main(["--saida", str(saida)]) == 2
    capsys.readouterr()


def test_jobs_fora_do_ar_e_pre_condicao():
    class Parado:
        def disponivel(self):
            return False

    with pytest.raises(operar.PreCondicao, match="espelho"):
        pi.inicio_dos_jobs(Parado())


def test_consultas_no_banco(postgres_servidor, banco_serving):
    """Escolha do contrato, marcos e chegadas contra o Postgres, com o histórico reduzido."""
    import io

    import psycopg

    from db.tests.fixtures import apagar_banco
    from simulator import pagamento_marcado
    from simulator.tests.conftest import carregar_reduzida, novo_banco_migrado

    admin, simulador = novo_banco_migrado(postgres_servidor)
    carregar_reduzida(simulador, saida=io.StringIO())
    try:
        with psycopg.connect(admin, autocommit=True) as oltp, \
                psycopg.connect(banco_serving, autocommit=True) as serving:
            dia = pagamento_marcado.ultimo_dia_fechado(oltp)
            linhas = oltp.execute(
                "SELECT c.contrato_id, c.cliente_id, c.saldo_devedor, min(p.data_vencimento) "
                "FROM core.contrato c JOIN core.parcela p USING (contrato_id) "
                "WHERE c.status = 'ativo' AND p.status = 'vencida' "
                "GROUP BY 1, 2, 3").fetchall()
            for contrato_id, cliente_id, saldo, vencida in linhas:
                dias = (dia - vencida).days
                serving.execute(
                    "INSERT INTO serving.posicao_contrato (contrato_id, cliente_id, modalidade, "
                    "uf, safra, saldo_devedor, dias_atraso, faixa_atraso, provisao_estimada, "
                    "status, data_referencia, lsn) VALUES (%s, %s, 'pessoal', 'SP', '2026-01', %s, "
                    "%s, %s, 0, 'ativo', %s, 1)",
                    (contrato_id, cliente_id, saldo, dias, pi.faixa(dias), dia))

            agora, marcos = pi.ler_marcos(oltp, serving)
            assert marcos["core.contrato"] <= agora and marcos["serving.alerta"] is None
            with pytest.raises(operar.PreCondicao, match="parado há pouco"):
                pi.conferir_silencio(agora, marcos)  # a carga acabou de terminar

            contrato = pi.escolher_contrato(oltp, serving, 45)
            assert contrato["faixa_antes"] != contrato["faixa_esperada"]
            assert pi.escolher_contrato(oltp, serving, 45, contrato["contrato_id"]) == contrato
            with pytest.raises(operar.PreCondicao, match="não serve"):
                pi.escolher_contrato(oltp, serving, 45, 999_999_999)

            pagamento_marcado.executar(simulador, contrato["contrato_id"], vencida=True)
            (commit_em,) = oltp.execute(
                "SELECT atualizado_em FROM core.contrato WHERE contrato_id = %s",
                (contrato["contrato_id"],)).fetchone()
            assert pi.ler_chegadas(serving, contrato, commit_em) == dict.fromkeys(pi.JOBS)
            serving.execute("UPDATE serving.posicao_contrato SET faixa_atraso = %s "
                            "WHERE contrato_id = %s",
                            (contrato["faixa_esperada"], contrato["contrato_id"]))
            chegadas = pi.ler_chegadas(serving, contrato, commit_em)
            assert chegadas["posicao"] > commit_em and chegadas["espelho"] is None
            # A faixa prevista é a que a parcela seguinte passa a definir.
            (vencida,) = oltp.execute(
                "SELECT min(data_vencimento) FROM core.parcela WHERE contrato_id = %s "
                "AND status = 'vencida'", (contrato["contrato_id"],)).fetchone()
            assert pi.faixa((dia - vencida).days) == contrato["faixa_esperada"]
    finally:
        apagar_banco(postgres_servidor, psycopg.conninfo.conninfo_to_dict(admin)["dbname"])
