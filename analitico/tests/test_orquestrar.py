"""Orquestrador da VM com firewall e jobs falsos: a regra ampla sempre fecha."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest

from analitico import orquestrar
from analitico.orquestrar import Fim

AGORA = datetime(2026, 12, 30, 8, 0, tzinfo=UTC)  # 05:00 em Brasília


class FirewallFalso:
    def __init__(self, sobras=(), falha_ao_criar=False, falha_ao_apagar=False):
        self.regras = {"permitir-ip-local", *sobras}
        self.eventos: list[tuple[str, str]] = []
        self.falha_ao_criar = falha_ao_criar
        self.falha_ao_apagar = falha_ao_apagar

    def listar(self):
        return sorted(self.regras)

    def criar(self, nome):
        self.eventos.append(("criar", nome))
        if self.falha_ao_criar:
            raise RuntimeError("403 no ARM")
        self.regras.add(nome)

    def apagar(self, nome):
        self.eventos.append(("apagar", nome))
        if self.falha_ao_apagar:
            raise RuntimeError("503 no ARM")
        self.regras.discard(nome)

    @property
    def amplas(self):
        return [r for r in self.regras if r.startswith(orquestrar.PREFIXO_REGRA)]


class JobsFalsos:
    def __init__(self, fins=(), ativos=(), erro_ao_esperar=None):
        self.fins = list(fins)
        self.ativos = list(ativos)
        self.disparos: list[tuple[int, dict]] = []
        self.cancelados: list[int] = []
        self.erro_ao_esperar = erro_ao_esperar

    def id_do_job(self, nome):
        return {orquestrar.JOB_CARGA: 11, orquestrar.JOB_TREINO: 12}[nome]

    def runs_ativos(self, job_id):
        return self.ativos

    def disparar(self, job_id, parametros):
        self.disparos.append((job_id, dict(parametros)))
        return 500 + len(self.disparos)

    def fim(self, run_id):
        if self.erro_ao_esperar:
            raise self.erro_ao_esperar
        return self.fins.pop(0) if self.fins else None

    def cancelar(self, run_id):
        self.cancelados.append(run_id)


class Relogio:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def dormir(self, s):
        self.t += s


def _carga(firewall, jobs, tmp_path, env=None, prazo_s=3600):
    relogio = Relogio()
    return orquestrar.carga(env or {}, firewall, jobs, relogio=relogio, agora=lambda: AGORA,
                            dormir=relogio.dormir, arquivo=tmp_path / "firewall.json",
                            prazo_s=prazo_s)


def _estado(tmp_path):
    return json.loads((tmp_path / "firewall.json").read_text(encoding="utf-8"))


def test_fecha_a_sobra_antes_de_abrir_e_fecha_no_sucesso(tmp_path, capsys):
    firewall = FirewallFalso(sobras=["databricks-carga-202612290800"])
    jobs = JobsFalsos(fins=[None, None, Fim("SUCCESS")])
    assert _carga(firewall, jobs, tmp_path) == 0
    assert firewall.eventos == [("apagar", "databricks-carga-202612290800"),
                                ("criar", "databricks-carga-202612300800"),
                                ("apagar", "databricks-carga-202612300800")]
    assert firewall.amplas == [] and "permitir-ip-local" in firewall.regras
    assert jobs.disparos == [(11, {})]
    assert _estado(tmp_path)["status"] == "fechada"
    logs = capsys.readouterr().err
    assert '"firewall_aberto"' in logs and '"firewall_fechado"' in logs
    assert '"segundos_aberta": 60.0' in logs


@pytest.mark.parametrize("fim", [Fim("FAILED", "erro no job"), Fim("CANCELED")])
def test_fecha_quando_o_run_falha(tmp_path, fim):
    firewall, jobs = FirewallFalso(), JobsFalsos(fins=[fim])
    assert _carga(firewall, jobs, tmp_path) == 1
    assert firewall.amplas == [] and _estado(tmp_path)["status"] == "fechada"


@pytest.mark.parametrize("erro", [RuntimeError("API fora"), KeyboardInterrupt()])
def test_fecha_em_excecao_e_ctrl_c_e_cancela_o_run(tmp_path, erro):
    firewall, jobs = FirewallFalso(), JobsFalsos(erro_ao_esperar=erro)
    with pytest.raises(type(erro)):
        _carga(firewall, jobs, tmp_path)
    assert firewall.amplas == [] and jobs.cancelados == [501]
    assert _estado(tmp_path)["status"] == "fechada"


def test_falha_ao_criar_a_regra_nao_dispara(tmp_path):
    firewall, jobs = FirewallFalso(falha_ao_criar=True), JobsFalsos()
    with pytest.raises(RuntimeError):
        _carga(firewall, jobs, tmp_path)
    assert jobs.disparos == [] and firewall.amplas == []


def test_prazo_de_60_min_cancela_e_fecha(tmp_path):
    firewall, jobs = FirewallFalso(), JobsFalsos(fins=[])
    assert _carga(firewall, jobs, tmp_path, prazo_s=3600) == 1
    assert jobs.cancelados == [501] and firewall.amplas == []


def test_estado_aberto_durante_a_carga(tmp_path):
    vistos = []

    class JobsQueOlham(JobsFalsos):
        def fim(self, run_id):
            vistos.append(_estado(tmp_path))
            return Fim("SUCCESS")

    assert _carga(FirewallFalso(), JobsQueOlham(), tmp_path) == 0
    assert vistos[0]["status"] == "aberta" and vistos[0]["regra"].startswith("databricks-carga-")
    assert vistos[0]["aberta_em"] == AGORA.isoformat()


def test_recusa_com_run_ativo_sem_abrir(tmp_path):
    firewall, jobs = FirewallFalso(), JobsFalsos(ativos=[499])
    with pytest.raises(orquestrar.PreCondicao, match="run ativo"):
        _carga(firewall, jobs, tmp_path)
    assert firewall.eventos == [] and jobs.disparos == []


def test_repetir_um_dia_passa_o_parametro_e_abre_a_regra(tmp_path):
    firewall, jobs = FirewallFalso(), JobsFalsos(fins=[Fim("SUCCESS")])
    relogio = Relogio()
    assert orquestrar.carga({}, firewall, jobs, relogio=relogio, agora=lambda: AGORA,
                            dormir=relogio.dormir, arquivo=tmp_path / "firewall.json",
                            forcar="2025-06-30") == 0
    assert jobs.disparos == [(11, {"forcar_data_referencia": "2025-06-30"})]
    assert [e for e, _ in firewall.eventos] == ["criar", "apagar"]


def test_carga_pausada_sai_com_zero_sem_disparar(tmp_path, capsys):
    assert _carga(None, None, tmp_path, env={"CARGA_PAUSADA": "1"}) == 0
    assert '"carga_pausada"' in capsys.readouterr().err
    assert not (tmp_path / "firewall.json").exists()


@pytest.mark.parametrize(
    ("env", "trecho"),
    [({}, "DATABRICKS_HOST"),
     ({"DATABRICKS_HOST": "https://x", "DATABRICKS_TOKEN": "t"}, "credencial do firewall")],
)
def test_recusa_sem_host_ou_sem_credencial_do_firewall(monkeypatch, env, trecho, capsys):
    monkeypatch.setattr("analitico.segredos.ler_env", lambda: dict(env))
    monkeypatch.setattr(orquestrar, "JobsDatabricks", lambda cliente: JobsFalsos())
    monkeypatch.setattr("analitico.segredos.workspace", lambda valores: object())
    assert orquestrar.main(["carga"]) == 2
    assert trecho in capsys.readouterr().err


def test_treino_nao_abre_o_firewall_e_respeita_o_confirmar():
    jobs = JobsFalsos(fins=[Fim("SUCCESS"), Fim("SUCCESS")])
    relogio = Relogio()
    assert orquestrar.treino(jobs, False, relogio=relogio, dormir=relogio.dormir) == 0
    assert orquestrar.treino(jobs, True, relogio=relogio, dormir=relogio.dormir) == 0
    assert jobs.disparos == [(12, {"modo": "planejar"}), (12, {"modo": "treinar"})]
    with pytest.raises(orquestrar.PreCondicao):
        orquestrar.treino(JobsFalsos(ativos=[1]), True)


def test_agendar_em_horario_de_brasilia():
    crontab = {"texto": "0 1 * * * outra-tarefa\n"}
    conteudo = orquestrar.agendar("05:00", False, lambda: crontab["texto"],
                                  lambda c: crontab.update(texto=c), fuso_local=UTC)
    assert "outra-tarefa" in conteudo
    [linha] = [li for li in conteudo.splitlines() if orquestrar.MARCA_CRON in li]
    assert linha.startswith("0 8 * * * ") and "make carga-diaria" in linha
    assert "PATH=$HOME/.local/bin:" in linha  # o cron não acha o `uv` sem isso
    # Reagendar troca a linha; remover tira só a nossa.
    orquestrar.agendar("05:30", False, lambda: crontab["texto"],
                       lambda c: crontab.update(texto=c), fuso_local=UTC)
    assert crontab["texto"].count(orquestrar.MARCA_CRON) == 1 and "30 8 * * *" in crontab["texto"]
    orquestrar.agendar(None, True, lambda: crontab["texto"], lambda c: crontab.update(texto=c))
    assert crontab["texto"] == "0 1 * * * outra-tarefa\n"
    assert "0 5 * * *" in orquestrar.linha_cron("05:00", fuso_local=ZoneInfo("America/Sao_Paulo"))
    with pytest.raises(orquestrar.PreCondicao):
        orquestrar.linha_cron("25:00")


def test_status_so_le_e_mostra_o_indisponivel(capsys):
    def consulta():
        return [("r1", "concluida", "2026-12-30", "2025-06-30", AGORA, None)]

    def quebrado():
        raise ConnectionError("sem rede")

    saida = orquestrar.status({}, FirewallFalso(sobras=["databricks-carga-1"]), JobsFalsos(),
                              consulta, quebrado)
    assert saida["execucoes"][0]["status"] == "concluida"
    assert saida["regras_abertas"] == ["databricks-carga-1"]
    assert saida["runs_ativos"] == {orquestrar.JOB_CARGA: [], orquestrar.JOB_TREINO: []}
    assert saida["em_uso"] == "indisponível: ConnectionError"
    assert json.loads(capsys.readouterr().out)["regras_abertas"] == ["databricks-carga-1"]


def test_fechar_sobra_apaga_so_as_regras_da_carga():
    firewall = FirewallFalso(sobras=["databricks-carga-a", "databricks-carga-b"])
    assert orquestrar.fechar_sobra(firewall) == ["databricks-carga-a", "databricks-carga-b"]
    assert firewall.regras == {"permitir-ip-local"}


def test_falha_ao_apagar_nao_grava_fechada(tmp_path, capsys):
    firewall = FirewallFalso(falha_ao_apagar=True)
    with pytest.raises(RuntimeError, match="503"):
        _carga(firewall, JobsFalsos(fins=[Fim("SUCCESS")]), tmp_path)
    estado = json.loads((tmp_path / "firewall.json").read_text(encoding="utf-8"))
    assert estado["status"] == "falha_ao_fechar" and estado["fechada_em"] is None
    assert firewall.amplas  # a regra continua lá, e o monitor alerta pelo estado
    assert '"firewall_nao_fechado"' in capsys.readouterr().err


def test_estado_aberto_gravado_antes_de_criar_a_regra(tmp_path):
    arquivo = tmp_path / "firewall.json"

    class Espiao(FirewallFalso):
        def criar(self, nome):
            self.visto = json.loads(arquivo.read_text(encoding="utf-8"))["status"]
            super().criar(nome)

    firewall = Espiao()
    _carga(firewall, JobsFalsos(fins=[Fim("SUCCESS")]), tmp_path)
    assert firewall.visto == "aberta"


def test_segunda_carga_ao_mesmo_tempo_sai_sem_tocar_no_firewall(tmp_path):
    firewall, jobs = FirewallFalso(), JobsFalsos(fins=[Fim("SUCCESS")])
    with orquestrar.trava(tmp_path / "carga.lock"), \
            pytest.raises(orquestrar.PreCondicao, match="outra carga"):
        _carga(firewall, jobs, tmp_path)
    assert firewall.eventos == [] and jobs.disparos == []
    # Solta a trava no fim: a próxima carga roda.
    assert _carga(firewall, jobs, tmp_path) == 0


def _firewall_arm(rotas):
    """FirewallArm com o ARM simulado; `rotas` decide a resposta de cada pedido."""
    import httpx

    pedidos = []

    def responder(pedido):
        pedidos.append((pedido.method, pedido.url.path))
        return rotas(pedido)

    class Credencial:
        def get_token(self, escopo):
            return type("T", (), {"token": "t"})()

    arm = orquestrar.FirewallArm("sub", "pg", "", "", "", transporte=httpx.MockTransport(
        responder), credencial=Credencial(), dormir=lambda s: None, prazo_s=60)
    return arm, pedidos


def test_firewall_arm_confere_a_regra_e_nao_a_operacao_da_regiao():
    import httpx

    operacao = ("https://management.azure.com/subscriptions/sub/providers/"
                "Microsoft.DBforPostgreSQL/locations/brazilsouth/azureAsyncOperation/1")
    existe = {"agora": False, "consultas": 0}

    def rotas(pedido):
        if "azureAsyncOperation" in pedido.url.path:
            return httpx.Response(403, json={"error": {"code": "AuthorizationFailed"}})
        if pedido.method == "PUT":
            return httpx.Response(202, headers={"Azure-AsyncOperation": operacao})
        if pedido.method == "DELETE":
            return httpx.Response(202, headers={"Azure-AsyncOperation": operacao})
        existe["consultas"] += 1
        # A regra aparece (e some) só na segunda consulta, como no ARM.
        if existe["consultas"] % 2 == 0:
            existe["agora"] = not existe["agora"]
        return httpx.Response(200 if existe["agora"] else 404, json={"name": "r"})

    arm, pedidos = _firewall_arm(rotas)
    arm.criar("databricks-carga-1")
    arm.apagar("databricks-carga-1")
    assert not any("azureAsyncOperation" in caminho for _, caminho in pedidos)
    assert [m for m, _ in pedidos] == ["PUT", "GET", "GET", "DELETE", "GET", "GET"]


def test_firewall_arm_falha_se_a_regra_nao_some_no_prazo():
    import httpx

    def rotas(pedido):
        return httpx.Response(202 if pedido.method == "DELETE" else 200, json={"name": "r"})

    arm, _ = _firewall_arm(rotas)
    arm._prazo_s = 0
    with pytest.raises(TimeoutError, match="não sumiu"):
        arm.apagar("databricks-carga-1")


def test_fechar_sobra_normaliza_o_estado_de_falha_ao_fechar(tmp_path):
    arquivo = tmp_path / "firewall.json"
    orquestrar.gravar_estado(arquivo, {"regra": "databricks-carga-a", "status": "falha_ao_fechar",
                                       "aberta_em": AGORA.isoformat(), "fechada_em": None})
    firewall = FirewallFalso(sobras=["databricks-carga-a"])
    assert orquestrar.fechar_sobra(firewall, arquivo, agora=lambda: AGORA) == \
        ["databricks-carga-a"]
    estado = json.loads(arquivo.read_text(encoding="utf-8"))
    assert estado["status"] == "fechada" and estado["fechada_em"] == AGORA.isoformat()
