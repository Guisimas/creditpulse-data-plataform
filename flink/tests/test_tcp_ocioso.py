"""Um pagamento depois que a rede corta, em silêncio, as conexões ociosas dos jobs com o Postgres.

O corte descarta os pacotes das conexões existentes nos dois sentidos, sem avisar nenhuma das
pontas; conexões novas funcionam. É o que a rede entre a VM e o banco faz depois de minutos sem
tráfego. O arquivo vem depois dos `test_streaming*.py` na ordem alfabética porque cria uma transição
de faixa na pilha compartilhada pela sessão.
"""

from __future__ import annotations

from datetime import UTC, datetime

import psycopg
import pytest

from flink import pagamento_isolado as medicao
from flink import reconciliar
from flink.tests.conftest import esperar_ate
from simulator import pagamento_marcado
from simulator.configuracao import carregar

pytestmark = pytest.mark.lento

IMAGEM_CORTE = "alpine:3.22"


def _portas_abertas(tm) -> set[int]:
    saida = tm.exec_run(["cat", "/proc/net/tcp", "/proc/net/tcp6"]).output.decode()
    return {c["porta_local"] for c in medicao.ler_sockets(saida) if c["estabelecida"]}


def _cortar(tm, portas: set[int]) -> None:
    """Descarta os pacotes dessas conexões, com um contêiner na mesma rede do TaskManager."""
    regras = [
        regra for p in sorted(portas) for regra in (
            f"iptables -A OUTPUT -p tcp --sport {p} --dport {medicao.PORTA_BANCO} -j DROP",
            f"iptables -A INPUT -p tcp --sport {medicao.PORTA_BANCO} --dport {p} -j DROP")]
    comando = " && ".join(["apk add --no-cache iptables > /dev/null", *regras])
    tm.client.containers.run(IMAGEM_CORTE, ["sh", "-c", comando], remove=True,
                             network_mode=f"container:{tm.id}", cap_add=["NET_ADMIN"])


def test_pagamento_chega_em_60_s_depois_do_corte_silencioso(streaming):
    s = streaming(["validador", *medicao.JOBS])
    tm = s.taskmanager.get_wrapped_container()
    antigas = _portas_abertas(tm)
    assert len(antigas) >= len(medicao.JOBS), "cada job precisa ter conexão aberta com o banco"
    _cortar(tm, antigas)
    # Sem o keepalive, as conexões mortas continuariam estabelecidas para o sistema.
    esperar_ate(lambda: not antigas & _portas_abertas(tm), timeout_s=180, passo_s=5)

    carencia = carregar()["atraso"]["atraso_maximo_dias"]
    with psycopg.connect(s.captura.dsn_admin, autocommit=True) as oltp, \
            psycopg.connect(s.dsn_serving_admin, autocommit=True) as serving:
        contrato = medicao.escolher_contrato(oltp, serving, carencia)
        pagamento_marcado.executar(s.captura.dsn_simulador, contrato["contrato_id"], vencida=True)
        (commit_em,) = oltp.execute(
            "SELECT atualizado_em FROM core.contrato WHERE contrato_id = %s",
            (contrato["contrato_id"],)).fetchone()
        chegadas, _ = medicao.acompanhar(
            lambda: medicao.ler_chegadas(serving, contrato, commit_em),
            lambda: {"em": datetime.now(UTC).isoformat()}, maximo_s=300)
        resultado = medicao.avaliar(commit_em, chegadas)
        assert resultado["ok"], resultado
        transicoes = serving.execute(
            "SELECT faixa_anterior, faixa_nova FROM serving.transicao_faixa "
            "WHERE contrato_id = %s AND gravado_em > %s",
            (contrato["contrato_id"], commit_em)).fetchall()
    assert transicoes == [(contrato["faixa_antes"], contrato["faixa_esperada"])]

    def diferencas() -> list:
        oltp_mod, oltp_status = reconciliar.ler_oltp(s.captura.dsn_admin)
        serv_mod, serv_status, duplicidades = reconciliar.ler_serving(s.dsn_serving_admin)
        return reconciliar.diferencas({
            "por_modalidade": reconciliar.comparar_modalidades(oltp_mod, serv_mod),
            "por_status": reconciliar.comparar_status(oltp_status, serv_status),
            "duplicidades": duplicidades})

    # O pagamento muda a parcela e o contrato, em tópicos diferentes: a carteira pode chegar com a
    # faixa nova e o saldo antigo, e acertar no lote seguinte.
    try:
        esperar_ate(lambda: not diferencas(), timeout_s=60, passo_s=2)
    except TimeoutError:
        raise AssertionError(f"serving não reconciliou: {diferencas()}") from None
