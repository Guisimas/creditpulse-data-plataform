"""Orquestrador da VM: firewall do Postgres e disparo dos jobs do Databricks.

Uso: `python -m analitico.orquestrar <subcomando>`:
- `carga [--forcar-data-referencia AAAA-MM-DD]`: fecha as regras `databricks-carga-*` que
  sobraram, abre uma regra ampla, dispara o job `creditpulse-carga-diaria` (com a data, ele repete
  aquele dia sem ler partição nova), espera o fim (prazo de 60 min, depois cancela) e fecha a regra
  em `finally`, inclusive com Ctrl+C. Com `CARGA_PAUSADA=1`, sai com 0 sem disparar;
- `treino [--confirmar]`: dispara o `creditpulse-treino-pd` (sem `--confirmar`, só o plano das
  datas) e espera; não abre o firewall, porque o treino lê só o estado Delta;
- `status`: últimas execuções (`serving.carga_diaria`, papel `api_reader`), runs ativos, regras
  abertas e a versão com o alias `em_uso`;
- `fechar-sobra`: apaga as regras `databricks-carga-*` (chamado antes de remover o ambiente);
- `agendar --hora HH:MM | --remover`: a linha do `cron` da VM, no horário de Brasília.

O orquestrador não escreve no banco. O estado da regra vai para `observability/.estado/
firewall.json`, que o monitor lê para alertar sobre regra esquecida aberta.
Saída: 0 sucesso, 1 o job falhou ou passou do prazo, 2 pré-condição (nada foi disparado).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from analitico.log_json import Log

RAIZ = Path(__file__).resolve().parents[1]
ARQUIVO_ESTADO = RAIZ / "observability" / ".estado" / "firewall.json"
PREFIXO_REGRA = "databricks-carga-"
JOB_CARGA = "creditpulse-carga-diaria"
JOB_TREINO = "creditpulse-treino-pd"
PRAZO_S = 60 * 60
INTERVALO_S = 30
BRASILIA = ZoneInfo("America/Sao_Paulo")
MARCA_CRON = "# creditpulse-carga-diaria"
RG_AMBIENTE = "rg-creditpulse"
API_PG = "2022-12-01"

log = Log()


class PreCondicao(Exception):
    pass


class Firewall(Protocol):
    def listar(self) -> list[str]: ...
    def criar(self, nome: str) -> None: ...
    def apagar(self, nome: str) -> None: ...


@dataclass(frozen=True)
class Fim:
    resultado: str  # SUCCESS, FAILED, CANCELED, TIMEDOUT...
    mensagem: str = ""


class Jobs(Protocol):
    def id_do_job(self, nome: str) -> int: ...
    def runs_ativos(self, job_id: int) -> list[int]: ...
    def disparar(self, job_id: int, parametros: Mapping[str, str]) -> int: ...
    def fim(self, run_id: int) -> Fim | None: ...
    def cancelar(self, run_id: int) -> None: ...


# ---------------------------------------------------------------- clientes de verdade


class FirewallArm:
    """Regras do firewall do Flexible Server pela API do Azure Resource Manager."""

    def __init__(self, assinatura: str, servidor: str, tenant: str, cliente: str, segredo: str,
                 grupo: str = RG_AMBIENTE) -> None:
        from azure.identity import ClientSecretCredential

        self._credencial = ClientSecretCredential(tenant, cliente, segredo)
        self._base = (f"https://management.azure.com/subscriptions/{assinatura}/resourceGroups/"
                      f"{grupo}/providers/Microsoft.DBforPostgreSQL/flexibleServers/{servidor}/"
                      "firewallRules")

    def _http(self) -> Any:
        import httpx

        token = self._credencial.get_token("https://management.azure.com/.default").token
        return httpx.Client(headers={"Authorization": f"Bearer {token}"}, timeout=60,
                            params={"api-version": API_PG})

    def _esperar(self, http: Any, resposta: Any) -> None:
        resposta.raise_for_status()
        operacao = resposta.headers.get("Azure-AsyncOperation") or resposta.headers.get("Location")
        if resposta.status_code not in (201, 202) or not operacao:
            return
        limite = time.monotonic() + 600
        while time.monotonic() < limite:
            time.sleep(5)
            estado = http.get(operacao, params={})
            estado.raise_for_status()
            status = (estado.json() or {}).get("status", "Succeeded") if estado.content else \
                "Succeeded"
            if status in ("Succeeded", "Failed", "Canceled"):
                if status != "Succeeded":
                    raise RuntimeError(f"operação no firewall terminou como {status}")
                return
        raise TimeoutError("operação no firewall sem resposta em 10 min")

    def listar(self) -> list[str]:
        with self._http() as http:
            resposta = http.get(self._base)
            resposta.raise_for_status()
            return sorted(r["name"] for r in resposta.json().get("value", []))

    def criar(self, nome: str) -> None:
        corpo = {"properties": {"startIpAddress": "0.0.0.0", "endIpAddress": "255.255.255.255"}}
        with self._http() as http:
            self._esperar(http, http.put(f"{self._base}/{nome}", json=corpo))

    def apagar(self, nome: str) -> None:
        with self._http() as http:
            resposta = http.delete(f"{self._base}/{nome}")
            if resposta.status_code == 404:
                return
            self._esperar(http, resposta)


class JobsDatabricks:
    def __init__(self, cliente: Any) -> None:
        self._w = cliente

    def id_do_job(self, nome: str) -> int:
        achados = [j.job_id for j in self._w.jobs.list(name=nome)]
        if len(achados) != 1:
            raise PreCondicao(f"job {nome}: {len(achados)} encontrados (rode `make "
                              "analitico-publicar`)")
        return achados[0]

    def runs_ativos(self, job_id: int) -> list[int]:
        return [r.run_id for r in self._w.jobs.list_runs(job_id=job_id, active_only=True)]

    def disparar(self, job_id: int, parametros: Mapping[str, str]) -> int:
        return self._w.jobs.run_now(job_id=job_id, job_parameters=dict(parametros)).run_id

    def fim(self, run_id: int) -> Fim | None:
        estado = self._w.jobs.get_run(run_id).state
        ciclo = getattr(estado.life_cycle_state, "value", str(estado.life_cycle_state))
        if ciclo not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            return None
        resultado = getattr(estado.result_state, "value", None) or ciclo
        return Fim(resultado, estado.state_message or "")

    def cancelar(self, run_id: int) -> None:
        self._w.jobs.cancel_run(run_id)


# ---------------------------------------------------------------- passos


def gravar_estado(arquivo: Path, dados: Mapping[str, Any]) -> None:
    arquivo.parent.mkdir(parents=True, exist_ok=True)
    temporario = arquivo.with_suffix(".tmp")
    temporario.write_text(json.dumps(dados, ensure_ascii=False, default=str), encoding="utf-8")
    temporario.replace(arquivo)


def fechar_sobra(firewall: Firewall) -> list[str]:
    sobras = [r for r in firewall.listar() if r.startswith(PREFIXO_REGRA)]
    for regra in sobras:
        firewall.apagar(regra)
        log.aviso("firewall_sobra_fechada", regra=regra)
    return sobras


def esperar(jobs: Jobs, run_id: int, prazo_s: float, relogio: Callable[[], float],
            dormir: Callable[[float], None]) -> Fim:
    limite = relogio() + prazo_s
    while True:
        fim = jobs.fim(run_id)
        if fim is not None:
            return fim
        if relogio() >= limite:
            jobs.cancelar(run_id)
            log.erro("job_prazo_excedido", run_id=run_id, prazo_s=prazo_s)
            return Fim("TIMEDOUT", f"passou de {int(prazo_s // 60)} min e foi cancelado")
        dormir(INTERVALO_S)


def _recusar_se_ativo(jobs: Jobs, job_id: int, nome: str) -> None:
    ativos = jobs.runs_ativos(job_id)
    if ativos:
        raise PreCondicao(f"o job {nome} ainda tem run ativo ({ativos[0]}): espere ou cancele")


def carga(env: Mapping[str, str], firewall: Firewall, jobs: Jobs, *,
          relogio: Callable[[], float] = time.monotonic,
          agora: Callable[[], datetime] = lambda: datetime.now(UTC),
          dormir: Callable[[float], None] = time.sleep, arquivo: Path = ARQUIVO_ESTADO,
          prazo_s: float = PRAZO_S, forcar: str | None = None) -> int:
    if env.get("CARGA_PAUSADA") == "1":
        log.info("carga_pausada", dia_real=agora().astimezone(BRASILIA).date().isoformat())
        return 0
    job_id = jobs.id_do_job(JOB_CARGA)
    _recusar_se_ativo(jobs, job_id, JOB_CARGA)
    fechar_sobra(firewall)
    regra = f"{PREFIXO_REGRA}{agora():%Y%m%d%H%M}"
    aberta_em: datetime | None = None
    inicio = relogio()
    run_id: int | None = None
    fim: Fim | None = None
    restantes: list[str] = []
    try:
        firewall.criar(regra)
        aberta_em = agora()
        gravar_estado(arquivo, {"regra": regra, "status": "aberta",
                                "aberta_em": aberta_em.isoformat(), "fechada_em": None})
        log.info("firewall_aberto", regra=regra)
        # Repetir um dia (sem ler partição nova) também escreve no banco: precisa da regra.
        run_id = jobs.disparar(job_id, {"forcar_data_referencia": forcar} if forcar else {})
        log.info("job_disparado", job=JOB_CARGA, run_id=run_id, forcar_data_referencia=forcar)
        fim = esperar(jobs, run_id, prazo_s, relogio, dormir)
    except BaseException:
        if run_id is not None and fim is None:
            jobs.cancelar(run_id)
            log.erro("job_cancelado", run_id=run_id)
        raise
    finally:
        try:
            firewall.apagar(regra)
            restantes = fechar_sobra(firewall)
        finally:
            segundos = round(relogio() - inicio, 1)
            gravar_estado(arquivo, {"regra": regra, "status": "fechada",
                                    "aberta_em": aberta_em.isoformat() if aberta_em else None,
                                    "fechada_em": agora().isoformat()})
        log.info("firewall_fechado", regra=regra, segundos_aberta=segundos,
                 sobras_fechadas=len(restantes))
    ok = fim.resultado == "SUCCESS"
    (log.info if ok else log.erro)("carga_resultado", fim.mensagem[:300], run_id=run_id,
                                   resultado=fim.resultado)
    return 0 if ok else 1


def treino(jobs: Jobs, confirmar: bool, *, relogio: Callable[[], float] = time.monotonic,
           dormir: Callable[[float], None] = time.sleep, prazo_s: float = PRAZO_S) -> int:
    job_id = jobs.id_do_job(JOB_TREINO)
    _recusar_se_ativo(jobs, job_id, JOB_TREINO)
    modo = "treinar" if confirmar else "planejar"
    run_id = jobs.disparar(job_id, {"modo": modo})
    log.info("job_disparado", job=JOB_TREINO, run_id=run_id, modo=modo)
    try:
        fim = esperar(jobs, run_id, prazo_s, relogio, dormir)
    except BaseException:
        jobs.cancelar(run_id)
        raise
    ok = fim.resultado == "SUCCESS"
    (log.info if ok else log.erro)("treino_fim", fim.mensagem[:300], run_id=run_id,
                                   resultado=fim.resultado, modo=modo)
    return 0 if ok else 1


def linha_cron(hora: str, raiz: Path = RAIZ, fuso_local: Any = None) -> str:
    """A linha do `cron` para `hora` de Brasília, convertida para o fuso da VM."""
    h, m = (int(p) for p in hora.split(":"))
    if not (0 <= h < 24 and 0 <= m < 60):
        raise PreCondicao(f"hora inválida: {hora}")
    hoje = datetime.now(BRASILIA).replace(hour=h, minute=m, second=0, microsecond=0)
    local = hoje.astimezone(fuso_local) if fuso_local else hoje.astimezone()
    # O cron roda com PATH mínimo: o `uv` fica em ~/.local/bin.
    return (f"{local.minute} {local.hour} * * * cd {raiz} && "
            "PATH=$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin PYTHONUTF8=1 make carga-diaria "
            f">> $HOME/val/carga-diaria.log 2>&1 {MARCA_CRON}")


def agendar(hora: str | None, remover: bool, ler: Callable[[], str],
            gravar: Callable[[str], None], fuso_local: Any = None) -> str:
    linhas = [linha for linha in ler().splitlines() if MARCA_CRON not in linha]
    if not remover:
        if not hora:
            raise PreCondicao("informe --hora HH:MM ou --remover")
        linhas.append(linha_cron(hora, fuso_local=fuso_local))
    conteudo = "\n".join(linhas) + ("\n" if linhas else "")
    gravar(conteudo)
    log.info("carga_desagendada" if remover else "carga_agendada", hora_brasilia=hora)
    return conteudo


def _crontab_ler() -> str:
    saida = subprocess.run(["crontab", "-l"], capture_output=True, text=True)
    return saida.stdout if saida.returncode == 0 else ""


def _crontab_gravar(conteudo: str) -> None:
    subprocess.run(["crontab", "-"], input=conteudo, text=True, check=True)


def status(env: Mapping[str, str], firewall: Firewall | None, jobs: Jobs | None,
           consultar: Callable[[], list[tuple]] | None,
           alias: Callable[[], str | None] | None) -> dict[str, Any]:
    """Só leitura; cada parte que não responde aparece como indisponível."""
    def tentar(funcao: Callable[[], Any]) -> Any:
        try:
            return funcao()
        except Exception as erro:
            return f"indisponível: {type(erro).__name__}"

    saida: dict[str, Any] = {}
    if consultar:
        saida["execucoes"] = tentar(lambda: [
            {"execucao_id": e, "status": s, "dia_real": str(d), "data_referencia": str(r),
             "concluida_em": str(c), "motivo": m} for e, s, d, r, c, m in consultar()])
    if jobs:
        saida["runs_ativos"] = tentar(lambda: {
            nome: jobs.runs_ativos(jobs.id_do_job(nome)) for nome in (JOB_CARGA, JOB_TREINO)})
    if firewall:
        saida["regras_abertas"] = tentar(
            lambda: [r for r in firewall.listar() if r.startswith(PREFIXO_REGRA)])
    if alias:
        saida["em_uso"] = tentar(alias)
    print(json.dumps(saida, ensure_ascii=False, indent=2, default=str))
    return saida


# ---------------------------------------------------------------- montagem pelo .env


def montar_firewall(env: Mapping[str, str]) -> FirewallArm:
    faltando = [c for c in ("SUBSCRIPTION_ID", "PG_SERVIDOR", "FIREWALL_TENANT_ID",
                            "FIREWALL_CLIENTE_ID", "FIREWALL_SEGREDO") if not env.get(c)]
    if faltando:
        raise PreCondicao(f"credencial do firewall ausente ({', '.join(faltando)}): rode "
                          "`make env`")
    return FirewallArm(env["SUBSCRIPTION_ID"], env["PG_SERVIDOR"], env["FIREWALL_TENANT_ID"],
                       env["FIREWALL_CLIENTE_ID"], env["FIREWALL_SEGREDO"])


def montar_jobs(env: Mapping[str, str]) -> JobsDatabricks:
    if not env.get("DATABRICKS_HOST"):
        raise PreCondicao("DATABRICKS_HOST ausente no .env")
    from analitico.segredos import workspace

    try:
        return JobsDatabricks(workspace(env))
    except Exception as erro:
        raise PreCondicao(str(erro)) from erro


def _consulta_execucoes() -> list[tuple]:
    import psycopg

    from db.conexao import dsn_api

    with psycopg.connect(dsn_api()) as conn:
        return conn.execute(
            "SELECT execucao_id, status, dia_real, data_referencia, concluida_em, motivo "
            "FROM serving.carga_diaria ORDER BY iniciada_em DESC LIMIT 5").fetchall()


def _alias_em_uso(env: Mapping[str, str]) -> str | None:
    from analitico.escoragem import ALIAS, NOME_MODELO
    from analitico.segredos import workspace

    modelo = workspace(env).registered_models.get(NOME_MODELO, include_aliases=True)
    return next((f"{NOME_MODELO}/{a.version_num}" for a in modelo.aliases or []
                 if a.alias_name == ALIAS), None)


def main(argv: list[str] | None = None) -> int:
    from analitico.segredos import ler_env

    parser = argparse.ArgumentParser(prog="python -m analitico.orquestrar")
    sub = parser.add_subparsers(dest="comando", required=True)
    p_carga = sub.add_parser("carga")
    p_carga.add_argument("--forcar-data-referencia", type=date.fromisoformat)
    p_treino = sub.add_parser("treino")
    p_treino.add_argument("--confirmar", action="store_true")
    sub.add_parser("status")
    sub.add_parser("fechar-sobra")
    p_agendar = sub.add_parser("agendar")
    p_agendar.add_argument("--hora")
    p_agendar.add_argument("--remover", action="store_true")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    env = ler_env()
    try:
        if args.comando == "carga":
            if env.get("CARGA_PAUSADA") == "1":
                return carga(env, None, None)  # type: ignore[arg-type]
            jobs = montar_jobs(env)
            forcar = args.forcar_data_referencia
            return carga(env, montar_firewall(env), jobs,
                         forcar=forcar.isoformat() if forcar else None)
        if args.comando == "treino":
            return treino(montar_jobs(env), args.confirmar)
        if args.comando == "fechar-sobra":
            fechar_sobra(montar_firewall(env))
            return 0
        if args.comando == "agendar":
            agendar(args.hora, args.remover, _crontab_ler, _crontab_gravar)
            return 0
        firewall = montar_firewall(env) if env.get("FIREWALL_SEGREDO") else None
        jobs = montar_jobs(env) if env.get("DATABRICKS_HOST") else None
        status(env, firewall, jobs, _consulta_execucoes,
               (lambda: _alias_em_uso(env)) if jobs else None)
        return 0
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2


if __name__ == "__main__":
    sys.exit(main())
