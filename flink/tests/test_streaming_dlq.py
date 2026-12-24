"""Integração da DLQ: injeção do catálogo, DLQ certa, nenhum reinício e reprocessamento.

Com o simulador ao vivo (dia simulado de 2 s) para o watermark andar durante a espera do DQ-06.
"""

from __future__ import annotations

import time
from datetime import timedelta

import pytest

from connect.tests.conftest import simular_ao_vivo
from flink import falhas, operar, reconciliar
from flink.tests.conftest import esperar_ate, executar_sql

pytestmark = pytest.mark.lento

JOBS = ["validador", "posicao", "carteira", "espelho"]


@pytest.fixture(scope="module")
def s(streaming):
    return streaming(JOBS)


def _ler_reinicios(s) -> dict[str, int]:
    api = s.api()
    saida = {}
    for nome, job in operar.ativos(api).items():
        metricas = api._pedir("GET", f"/jobs/{job['jid']}/metrics?get=numRestarts")
        saida[nome] = int(float(metricas[0]["value"])) if metricas else 0
    return saida


def _reinicios(s) -> dict[str, int]:
    """Reinícios por job, lidos até duas leituras seguidas baterem.

    A REST do Flink guarda as métricas em cache (`metrics.fetcher.update-interval`, 10 s): logo
    depois de um reinício do taskmanager no módulo anterior, uma leitura isolada ainda pode vir
    velha e o reinício já ocorrido "aparecer" durante o teste.
    """
    anterior = _ler_reinicios(s)
    for _ in range(12):
        time.sleep(12)
        atual = _ler_reinicios(s)
        if atual == anterior:
            return atual
        anterior = atual
    return anterior


def _adaptadores(s):
    kafka = falhas.KafkaReal(s.captura.bootstrap)
    return kafka, falhas.RegistroReal(s.captura.registro), falhas.BancoReal(s.captura.dsn_debezium)


def test_catalogo_cai_na_dlq_certa_sem_reiniciar_job(s):
    antes = _reinicios(s)
    ao_vivo = simular_ao_vivo(s.captura, duracao_s=480)
    kafka, registro, banco = _adaptadores(s)
    catalogo = falhas.carregar_catalogo()
    execucao = falhas.injetar(kafka, registro, banco, catalogo)["execucao_id"]
    kafka.fechar()
    relatorio = falhas.conferir(kafka, catalogo, execucao, dominio_ativo=False, esperar_s=480)
    ao_vivo.join(timeout=600)
    assert relatorio["ok"], [c for c in relatorio["casos"] if c["ok"] is False]
    assert _reinicios(s) == antes
    # Outros módulos da sessão podem deixar jobs a mais (o arquivamento); os quatro seguem ativos.
    assert set(JOBS) <= set(operar.ativos(s.api()))


def test_reconciliacao_continua_zero(s):
    ultima: list[object] = [None]

    def bate() -> bool:
        oltp_mod, oltp_status = reconciliar.ler_oltp(s.captura.dsn_admin)
        serv_mod, serv_status, dup = reconciliar.ler_serving(s.dsn_serving_admin)
        ultima[0] = reconciliar.diferencas({
            "por_modalidade": reconciliar.comparar_modalidades(oltp_mod, serv_mod),
            "por_status": reconciliar.comparar_status(oltp_status, serv_status),
            "duplicidades": dup})
        return not ultima[0]

    try:
        esperar_ate(bate, timeout_s=600, passo_s=5)
    except TimeoutError:
        raise AssertionError(f"serving × oltp ainda difere: {ultima[0]!r}") from None


def test_dq06_reprocessado_reflete_no_serving_e_repetir_nao_duplica(s):
    kafka, registro, _ = _adaptadores(s)
    [(contrato_id, contratacao)] = executar_sql(
        s.captura.dsn_admin,
        "SELECT contrato_id, data_contratacao FROM core.contrato WHERE status = 'ativo' "
        "ORDER BY contrato_id LIMIT 1")
    vencimento = contratacao + timedelta(days=1)
    correcao = {"contrato_id": contrato_id, "data_vencimento": vencimento.isoformat(),
                "status": "vencida"}
    dq06 = [m for m in kafka.ler(falhas.DLQ_CDC) if m.cabecalhos.get("dlq.regra") == "DQ-06"]
    assert dq06, "a sessão deveria ter ao menos um DQ-06 da injeção"
    offset = dq06[-1].offset
    falhas.reprocessar(kafka, registro, offsets=[offset], correcao=correcao, confirmar=True)
    kafka.fechar()

    def refletiu() -> bool:
        linhas = executar_sql(s.dsn_serving_admin,
                              "SELECT dias_atraso, data_referencia FROM serving.posicao_contrato "
                              "WHERE contrato_id = %s", contrato_id)
        return bool(linhas) and linhas[0][0] == (linhas[0][1] - vencimento).days

    try:
        esperar_ate(refletiu, timeout_s=180, passo_s=3)
    except TimeoutError:
        novas = [m for m in kafka.ler(falhas.DLQ_CDC) if m.offset > offset]
        print("DIAGNOSTICO dq06 serving:", executar_sql(
            s.dsn_serving_admin, "SELECT dias_atraso, data_referencia, faixa_atraso, lsn "
            "FROM serving.posicao_contrato WHERE contrato_id = %s", contrato_id))
        print("DIAGNOSTICO dq06 contrato:", contrato_id, contratacao, "vencimento:", vencimento)
        print("DIAGNOSTICO dq06 dlq depois do reenvio:",
              [(m.offset, m.cabecalhos.get("dlq.regra"), m.cabecalhos.get("dlq.motivo"),
                m.cabecalhos) for m in novas][:5])
        for topico in ("cdc.core.parcela", "valido.core.parcela"):
            achadas = []
            for m in kafka.ler(topico):
                try:
                    _, _, env = falhas.decodificar(m.valor, registro)
                except Exception:  # noqa: BLE001  (diagnóstico)
                    continue
                depois = env.get("after") or {}
                if depois.get("parcela_id") == -2004:
                    achadas.append((m.particao, m.offset, m.cabecalhos, depois.get("contrato_id"),
                                    depois.get("status"), env.get("source", {}).get("ts_ms")))
            print("DIAGNOSTICO dq06", topico, "parcela -2004:", achadas)
        api = s.api()
        for nome, job in operar.ativos(api).items():
            detalhe = api._pedir("GET", f"/jobs/{job['jid']}") or {}
            for v in detalhe.get("vertices", []):
                marcas = api._pedir("GET", f"/jobs/{job['jid']}/vertices/{v['id']}/watermarks")
                print("DIAGNOSTICO dq06 watermark", nome, v["name"][:60], marcas)
        raise
    contar = ("SELECT (SELECT count(*) FROM serving.posicao_contrato), "
              "(SELECT count(*) FROM serving.transicao_faixa), "
              "(SELECT count(*) FROM serving.alerta)")
    # A transição e o alerta do primeiro reenvio chegam pelo espelho, depois da posição: a foto
    # "antes" só vale com as contagens paradas por um ciclo de checkpoint.
    antes = executar_sql(s.dsn_serving_admin, contar)[0]
    for _ in range(20):
        time.sleep(35)
        agora = executar_sql(s.dsn_serving_admin, contar)[0]
        if agora == antes:
            break
        antes = agora
    falhas.reprocessar(kafka, registro, offsets=[offset], correcao=correcao, confirmar=True)
    kafka.fechar()
    time.sleep(30)  # um ciclo de checkpoint para o reenvio passar pelos jobs
    assert executar_sql(s.dsn_serving_admin, contar)[0] == antes
