"""Prometheus, Grafana e monitor de verdade, a partir só dos arquivos versionados.

Sem banco, broker nem Flink por trás: prova que tudo sobe sem passo manual, que toda consulta é
aceita, que a falta de dado aparece como falta e que os alertas de componente fora disparam.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request

import pytest
import yaml

from observability.monitor.tests.provisionados import RAIZ, expressao, expressoes, regras

COMPOSE = yaml.safe_load((RAIZ / "docker-compose.yml").read_text(encoding="utf-8"))["services"]


def _json(url: str):
    with urllib.request.urlopen(url, timeout=10) as resposta:
        return json.loads(resposta.read())


def _esperar(condicao, timeout_s: float, o_que: str):
    limite = time.monotonic() + timeout_s
    ultimo = None
    while time.monotonic() < limite:
        try:
            ultimo = condicao()
            if ultimo:
                return ultimo
        except (OSError, KeyError, ValueError) as erro:
            ultimo = erro
        time.sleep(2)
    raise AssertionError(f"{o_que} em {timeout_s:.0f} s; último: {ultimo!r}")


@pytest.fixture(scope="module")
def pilha_observabilidade():
    """Devolve as URLs do Prometheus e do Grafana."""
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.image import DockerImage
    from testcontainers.core.network import Network

    def url(conteiner, porta: int) -> str:
        return f"http://{conteiner.get_container_host_ip()}:{conteiner.get_exposed_port(porta)}"

    pasta = RAIZ / "observability"
    servico = COMPOSE["monitor-saude"]
    with Network() as rede, DockerImage(path=RAIZ, dockerfile_path="docker/ops/Dockerfile",
                                        tag="creditpulse/ops:teste", clean_up=False) as imagem:
        monitor = (
            DockerContainer(str(imagem)).with_network(rede).with_network_aliases("monitor-saude")
            .with_envs(PG_HOST="banco-inexistente", PG_SIMULADOR_SENHA="x", PG_API_SENHA="x",
                       KAFKA_BOOTSTRAP="redpanda:9092", CARGA_DIARIA_INICIO="")
            .with_exposed_ports(9407).with_kwargs(entrypoint=servico["entrypoint"]))
        prometheus = (
            DockerContainer(COMPOSE["prometheus"]["image"]).with_network(rede)
            .with_network_aliases("prometheus").with_exposed_ports(9090)
            .with_volume_mapping(str(pasta / "prometheus.yml"),
                                 "/etc/prometheus/prometheus.yml", "ro"))
        grafana = (
            DockerContainer(COMPOSE["grafana"]["image"]).with_network(rede)
            .with_envs(**COMPOSE["grafana"]["environment"]).with_exposed_ports(3000)
            .with_kwargs(mem_limit=COMPOSE["grafana"]["mem_limit"])
            .with_volume_mapping(str(pasta / "grafana"), "/etc/grafana/provisioning", "ro"))
        with monitor as m, prometheus as p, grafana as g:
            _esperar(lambda: _json(f"{url(g, 3000)}/api/health")["database"] == "ok", 120,
                     "o Grafana não subiu")
            _esperar(lambda: any(
                s["value"][1] == "1" for s in _json(
                    f"{url(p, 9090)}/api/v1/query?query=up%7Bjob%3D%22monitor-saude%22%7D"
                )["data"]["result"]), 90, "o Prometheus não raspou o monitor")
            yield {"prometheus": url(p, 9090), "grafana": url(g, 3000), "monitor": url(m, 9407)}


def test_painel_e_regras_carregados_do_zero(pilha_observabilidade):
    grafana = pilha_observabilidade["grafana"]
    painel = _esperar(lambda: _json(f"{grafana}/api/dashboards/uid/saude-do-pipeline"), 60,
                      "o painel não foi carregado")
    assert painel["dashboard"]["title"] == "Saúde do pipeline"
    assert painel["meta"]["provisioned"]
    grupos = _json(f"{grafana}/api/prometheus/grafana/api/v1/rules")["data"]["groups"]
    carregadas = {r["name"] for g in grupos for r in g["rules"]}
    assert carregadas == {r["title"] for r in regras().values()}


def test_toda_expressao_e_avaliada_sem_erro(pilha_observabilidade):
    erros = {}
    for nome, expr in expressoes().items():
        consulta = urllib.parse.urlencode({"query": expr})
        try:
            _json(f"{pilha_observabilidade['prometheus']}/api/v1/query?{consulta}")
        except urllib.error.HTTPError as erro:
            erros[nome] = erro.read().decode()[:300]
    assert not erros


def test_sem_nada_por_tras_o_painel_diz_sem_dado(pilha_observabilidade):
    url = pilha_observabilidade["prometheus"]
    for nome, expr in expressoes().items():
        if not nome.startswith("painel Dentro da meta?"):
            continue
        consulta = urllib.parse.urlencode({"query": expr})
        (serie,) = _json(f"{url}/api/v1/query?{consulta}")["data"]["result"]
        assert float(serie["value"][1]) == -1, nome
    texto = urllib.request.urlopen(
        pilha_observabilidade["monitor"] + "/metrics", timeout=10).read().decode()
    assert 'creditpulse_saude_coleta_ok{fonte="serving"} 0.0' in texto


def test_componente_fora_dispara_e_os_demais_ficam_sem_dado(pilha_observabilidade):
    grafana = pilha_observabilidade["grafana"]
    por_titulo = {r["title"]: r for r in regras().values()}

    def estados() -> dict[str, dict]:
        grupos = _json(f"{grafana}/api/prometheus/grafana/api/v1/rules")["data"]["groups"]
        return {r["name"]: r for g in grupos for r in g["rules"]}

    fora = {t for t, r in por_titulo.items() if r["noDataState"] == "Alerting"}
    atual = _esperar(
        lambda: (e := estados()) and all(e[t]["state"] == "firing" for t in fora) and e, 240,
        "os alertas de componente fora não dispararam")
    # A regra ampla vem do arquivo do orquestrador, não de um componente: sem arquivo, nenhuma
    # regra foi aberta, e o alerta fica normal (não sem dado) com a pilha fora.
    locais = {"Regra ampla esquecida"}
    for titulo, regra in atual.items():
        assert regra["health"] != "error", (titulo, regra.get("lastError"))
        if titulo in locais:
            assert (regra["health"], regra["state"]) == ("ok", "inactive"), titulo
        elif titulo not in fora:
            assert regra["health"] == "nodata", titulo
    (alerta,) = atual["Conector parado"]["alerts"][:1]
    assert alerta["annotations"]["valor"] == "sem dado (1 = em RUNNING)"
    assert alerta["annotations"]["runbook"] == "docs/runbook.md#conector-parado"


# ------------------------------------------------------------------ o que cada consulta responde

D = "flink_taskmanager_job_task_operator_"
LIDOS = f'{D}numRecordsIn{{job_name="validador",operator_name="decodificar__DQ_01_"}}'
REPROVADOS = f'{D}regra_creditpulse_dq_reprovados_total{{job_name="validador",regra="DQ_02"}}'
JOBS = ("validador", "posicao", "carteira", "velocity", "concentracao", "espelho", "arquivamento")


def _execucao(nome: str, valores: str) -> dict:
    return {"series": f'flink_jobmanager_job_runningTime{{job_name="{nome}"}}', "values": valores}


# caso → (alerta, séries de entrada por minuto, valor esperado aos 10 min; None: sem dado)
CASOS = {
    "dlq acima do limite": ("dlq_alta", [
        {"series": LIDOS, "values": "0+1000x10"}, {"series": REPROVADOS, "values": "0+20x10"}], 2),
    "dlq sem reprovado nenhum": ("dlq_alta", [{"series": LIDOS, "values": "0+1000x10"}], 0),
    "dlq sem tráfego é normal": ("dlq_alta", [
        {"series": LIDOS, "values": "500x10"}, {"series": REPROVADOS, "values": "20x10"}], 0),
    "dlq sem o validador": ("dlq_alta", [], None),
    "sete jobs": ("job_fora", [_execucao(j, "0+60000x10") for j in JOBS], 7),
    "job reiniciando não conta": ("job_fora", [
        _execucao(j, "0x10" if j == "posicao" else "0+60000x10") for j in JOBS], 6),
    "job de teste não conta": ("job_fora", [_execucao("teste_dominio", "0+60000x10")], None),
    "o pior checkpoint": ("checkpoint_atrasado", [
        {"series": 'creditpulse_flink_checkpoint_em{job_name="posicao"}', "values": "500x10"},
        {"series": 'creditpulse_flink_checkpoint_em{job_name="espelho"}', "values": "590x10"},
    ], 100),
    "o maior lag": ("lag_alto", [
        {"series": 'creditpulse_flink_lag_mensagens{grupo="flink-posicao"}', "values": "1500x10"},
        {"series": 'creditpulse_flink_lag_mensagens{grupo="flink-espelho"}', "values": "3x10"},
    ], 1500),
}


@pytest.fixture(scope="module")
def promtool(tmp_path_factory):
    """Roda `promtool test rules` na imagem do Prometheus."""
    from testcontainers.core.container import DockerContainer

    pasta = tmp_path_factory.mktemp("promtool")
    conteiner = (
        DockerContainer(COMPOSE["prometheus"]["image"])
        .with_command(["test", "rules", "/t/testes.yml"])
        .with_kwargs(entrypoint="promtool", user="0")
        .with_volume_mapping(str(pasta), "/t", "ro"))

    def rodar(testes: dict) -> tuple[int, str]:
        (pasta / "testes.yml").write_text(yaml.safe_dump(testes), encoding="utf-8")
        with conteiner as c:
            processo = c.get_wrapped_container()
            return processo.wait(timeout=60)["StatusCode"], processo.logs().decode()

    return rodar


def test_as_consultas_dos_alertas_respondem_o_que_prometem(promtool):
    testes = [{
        "name": caso, "interval": "1m", "input_series": series,
        "promql_expr_test": [{
            "expr": expressao(regras()[uid]), "eval_time": "10m",
            "exp_samples": [] if esperado is None else [{"labels": "{}", "value": esperado}]}],
    } for caso, (uid, series, esperado) in CASOS.items()]
    codigo, saida = promtool({"evaluation_interval": "1m", "tests": testes})
    assert codigo == 0, saida
