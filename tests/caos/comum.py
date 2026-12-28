"""Experimentos de caos: o ambiente, o prazo da recuperação e o relatório.

Um experimento confere o estado inicial, provoca a falha, espera o pipeline voltar sozinho e compara
os resultados. O relatório sai sempre, inclusive de um teste reprovado, e nunca sobrescreve outro.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
import urllib.request
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from flink import comparar, operar, reconciliar, replay
from flink.log_json import Log

RAIZ = Path(__file__).resolve().parents[2]
EVIDENCIAS = RAIZ / "docs" / "evidencias" / "fase-5"
PRAZO_S = 600
ESPERA_INICIO_S = 120
LAG_META = 1000  # o mesmo limite do alerta "Lag alto"
FONTE = "creditpulse-caos-fonte"
IDENTIFICADORES = {"transicao_faixa": ("credito.contrato.faixa_atraso.v1", "evento_id"),
                   "alerta": ("credito.alerta.v1", "alerta_id")}

log = Log("caos")


class PreCondicao(RuntimeError):
    """Nenhuma falha foi provocada."""


class Reprovado(RuntimeError):
    """O experimento não chegou ao fim: o critério não foi atendido."""


class Ambiente:
    """O que os experimentos leem e mudam (substituído nos testes)."""

    def __init__(self) -> None:
        from connect.connect_api import Connect
        from db.conexao import dsn_admin_serving, dsn_debezium, dsn_simulador

        self.dsn_oltp, self.dsn_serving = dsn_debezium(), dsn_admin_serving()
        self.dsn_simulador = dsn_simulador()
        self.flink, self.connect = operar.Flink(), Connect()
        self.replay = replay.Ambiente(self.dsn_serving, self.dsn_oltp, self.flink)
        self.dormir: Callable[[float], None] = time.sleep

    def agora(self) -> datetime:
        return datetime.now(UTC)

    # ---------------------------------------------------------------- contêineres e HTTP

    def _docker(self, *args: str) -> str:
        return subprocess.run(["docker", *args], check=True, capture_output=True, text=True,
                              timeout=180, cwd=RAIZ).stdout.strip()

    def _http(self, url: str, **cabecalhos: str) -> str:
        pedido = urllib.request.Request(url, headers=cabecalhos)
        with urllib.request.urlopen(pedido, timeout=10) as resposta:
            return resposta.read().decode()

    def metrica(self, nome: str) -> float | None:
        """Uma métrica sem rótulo do `monitor-saude`; None se ela não foi publicada."""
        texto = self._http("http://127.0.0.1:9407/metrics")
        achado = re.search(rf"^{nome} (\S+)$", texto, re.MULTILINE)
        return float(achado.group(1)) if achado else None

    def simuladores(self) -> list[str]:
        return self._docker("ps", "-q", "--filter",
                            "label=com.docker.compose.service=simulator").split()

    def ligar_fonte(self) -> None:
        self._docker("compose", "--profile", "simulador", "run", "-d", "--rm", "--name", FONTE,
                     "simulator", "live")

    def parar_fonte(self) -> None:
        if self._docker("ps", "-q", "--filter", f"name=^{FONTE}$"):
            self._docker("stop", "-t", "60", FONTE)

    def derrubar_taskmanager(self) -> None:
        """SIGKILL pelo processo do host: com `docker kill`, o Docker não religa o contêiner."""
        conteiner = self._docker("compose", "--profile", "streaming", "ps", "-q", "taskmanager")
        pid = self._docker("inspect", "-f", "{{.State.Pid}}", conteiner)
        if not pid.isdigit() or int(pid) <= 1:
            raise PreCondicao("o taskmanager não está no ar")
        subprocess.run(["sudo", "-n", "kill", "-9", pid], check=True, timeout=30)

    # ---------------------------------------------------------------- estado do pipeline

    def jids(self) -> dict[str, str]:
        return {n: j["jid"] for n, j in operar.ativos(self.flink).items()
                if n in operar.ATIVOS and j["state"] == "RUNNING"}

    def conector(self) -> dict[str, Any]:
        return self.connect.estado() or {"conector": None, "tarefas": []}

    def lag(self, jobs: tuple[str, ...] = tuple(operar.ATIVOS)) -> dict[str, int | None]:
        return operar.atraso_por_grupo(f"flink-{j}" for j in jobs)

    def lsn(self) -> str:
        return self._sql(self.dsn_oltp, "SELECT pg_current_wal_lsn()::text")

    def captura_chegou(self, lsn: str) -> bool:
        return bool(self._sql(
            self.dsn_oltp, "SELECT pg_wal_lsn_diff(confirmed_flush_lsn, %s::pg_lsn) >= 0 "
            "FROM pg_replication_slots WHERE slot_name = 'creditpulse_slot'", lsn))

    def api_com_dado(self) -> bool:
        corpo = self._http("http://127.0.0.1:8000/v1/carteira",
                           **{"X-API-Key": os.environ.get("API_CHAVE_DEMO", "")})
        return bool(json.loads(corpo)["segmentos"])

    def relay_saudavel(self) -> bool:
        return self._http("http://127.0.0.1:9406/health") == "ok"

    def reinicios(self) -> dict[str, int]:
        """Contadores de reinício automático: por job, da tarefa do conector e dos contêineres.

        O dos jobs vem do Prometheus: a API do Flink segue devolvendo o valor antigo por minutos
        depois que um TaskManager morre.
        """
        corpo = json.loads(self._http(
            "http://127.0.0.1:9090/api/v1/query?query=flink_jobmanager_job_numRestarts"))
        contados = {s["metric"]["job_id"]: int(float(s["value"][1]))
                    for s in corpo["data"]["result"]}
        saida = {}
        for nome, jid in self.jids().items():
            if jid not in contados:
                raise RuntimeError(f"o Prometheus não tem o contador de reinícios do job {nome}")
            saida[f"job:{nome}"] = contados[jid]
        saida["conector"] = int(self.metrica("creditpulse_conector_reinicios_total") or 0)
        for servico in ("taskmanager", "jobmanager", "connect", "redpanda", "api", "alert-relay"):
            conteiner = self._docker("compose", "--profile", "*", "ps", "-q", servico)
            if conteiner:
                saida[f"contêiner:{servico}"] = int(
                    self._docker("inspect", "-f", "{{.RestartCount}}", conteiner))
        return saida

    # ---------------------------------------------------------------- bancos

    def _sql(self, dsn: str, comando: str, *params: Any) -> Any:
        import psycopg

        with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as conn:
            linha = conn.execute(comando, params).fetchone()
        return linha[0] if linha else None

    def banco_no_ar_desde(self) -> datetime | None:
        """Quando o Postgres subiu; None se ele não aceita conexão."""
        import psycopg

        try:
            return self._sql(self.dsn_oltp, "SELECT pg_postmaster_start_time()")
        except psycopg.Error:
            return None

    def marco_da_fonte(self) -> Any:
        from connect.reconciliar import marco_simulador

        return marco_simulador(self.dsn_oltp)

    def rajada(self) -> str:
        """Uma rajada do mesmo aparelho; devolve o identificador que vai no alerta."""
        from simulator import rajada_marcada

        return rajada_marcada.executar(self.dsn_simulador, "dispositivo")["entidade_id"]

    def envio_do_alerta(self, entidade: str) -> str | None:
        return self._sql(self.dsn_serving, "SELECT status_envio FROM serving.alerta "
                         "WHERE tipo = 'VELOCITY_CHECK' AND entidade_id = %s", entidade)

    def envios_abertos(self) -> int:
        return self.replay.envios_abertos()

    # ---------------------------------------------------------------- captura e checkpoints

    def parar_conector(self) -> None:
        self.connect.parar()

    def retomar_conector(self) -> None:
        self.connect.retomar()

    def posicao_do_conector(self) -> Any:
        """A posição guardada no Kafka Connect e a confirmada no slot."""
        return {"connect": self.connect.posicao(),
                "slot": self._sql(self.dsn_oltp, "SELECT confirmed_flush_lsn::text "
                                  "FROM pg_replication_slots WHERE slot_name = "
                                  "'creditpulse_slot'")}

    def eventos_de_retrato(self) -> int:
        from connect.reconciliar import ler_topicos

        return sum(1 for _, _, v in ler_topicos(["cdc.core.cliente", "cdc.core.contrato"])
                   if v and v.get("op") == "r")

    def ultimo_checkpoint(self, job: str) -> dict[str, Any] | None:
        return self.flink.ultimo_checkpoint(self.jids()[job])

    def checkpoint_restaurado(self, job: str) -> dict[str, Any] | None:
        dados = self.flink._pedir("GET", f"/jobs/{self.jids()[job]}/checkpoints") or {}
        restaurado = (dados.get("latest") or {}).get("restored")
        return restaurado and {
            "job": job, "id": restaurado["id"],
            "retomado_em": datetime.fromtimestamp(restaurado["restore_timestamp"] / 1000,
                                                  UTC).isoformat()}

    # ---------------------------------------------------------------- conferências

    def reconciliar(self) -> dict[str, Any]:
        """Banco × tópicos da captura, banco × serving e tópicos validados × data lake."""
        from connect.reconciliar import reconciliar_estado
        from flink.arquivo import reconciliar_arquivo

        captura = reconciliar_estado(self.dsn_oltp)
        relatorio = reconciliar.reconciliar(self.dsn_oltp, self.dsn_serving, "caos")
        relatorio["arquivo"] = reconciliar_arquivo()
        reconciliar.gravar_resumo(relatorio)
        diferencas = reconciliar.diferencas(relatorio)
        diferencas += [{"tabela": t["tabela"], "campo": "captura"}
                       for t in captura["tabelas"] if not t["ok"]]
        return {**relatorio, "captura": captura, "diferencas": diferencas}

    def identificadores(self) -> dict[str, dict[str, int]]:
        """Identificadores emitidos nos tópicos, quantos deles estão no serving e o que há a mais.

        O serving guarda as sessões anteriores, e os tópicos só a atual: o que sobra não é erro,
        desde que não cresça durante o experimento.
        """
        from connect.reconciliar import ler_topicos

        saida = {}
        for tabela, (topico, campo) in IDENTIFICADORES.items():
            emitidos = {str(v[campo]) for _, _, v in ler_topicos([topico]) if v}
            total = self._sql(self.dsn_serving, f"SELECT count(*) FROM serving.{tabela}")
            gravados = self._sql(
                self.dsn_serving, f"SELECT count(*) FROM serving.{tabela} "
                f"WHERE {campo}::text = ANY(%s)", sorted(emitidos))
            saida[tabela] = {"emitidos": len(emitidos), "gravados": gravados,
                             "fora_do_topico": total - gravados}
        return saida

    def entrega(self) -> dict[str, Any]:
        from alert_relay.entrega import medir

        return medir(self.dsn_serving)

    def guardar_ponto(self) -> str:
        return replay.guardar_ponto(self.replay).ponto_id

    def retrato(self) -> dict[str, Any]:
        return comparar.retrato(self.dsn_serving)

    def refazer_por_replay(self) -> str:
        plano = replay.planejar(self.replay, replay.PASTA, None, self.agora().isoformat())
        return replay.executar(self.replay, plano)["parte_de"]


# ------------------------------------------------------------------ esperas


def esperar(amb: Ambiente, condicao: Callable[[], Any], prazo_s: float, o_que: str,
            passo_s: float = 2) -> Any:
    inicio = amb.agora()
    while True:
        valor = condicao()
        if valor:
            return valor
        if (amb.agora() - inicio).total_seconds() >= prazo_s:
            raise Reprovado(f"{o_que}: não aconteceu em {prazo_s:.0f} s")
        amb.dormir(passo_s)


def pendencias(amb: Ambiente, lsn: str | None, consumo: bool = False) -> list[str]:
    """O que falta para o pipeline estar normal. Uma leitura que falha também é pendência."""
    faltam = []

    def conferir(nome: str, ok: Callable[[], bool]) -> None:
        try:
            if not ok():
                faltam.append(nome)
        except Exception as erro:  # noqa: BLE001  (durante a falha, qualquer fonte pode não responder)
            faltam.append(f"{nome} ({type(erro).__name__})")

    def conector() -> bool:
        estado = amb.conector()
        return estado["conector"] == "RUNNING" and set(estado["tarefas"]) == {"RUNNING"}

    conferir("jobs", lambda: set(amb.jids()) == set(operar.ATIVOS))
    conferir("conector", conector)
    if lsn:
        conferir("captura", lambda: amb.captura_chegou(lsn))
    conferir("lag", lambda: all(v is not None and v < LAG_META for v in amb.lag().values()))
    if consumo:
        conferir("api", amb.api_com_dado)
        conferir("alert-relay", amb.relay_saudavel)
    return faltam


def recuperar(amb: Ambiente, relatorio: dict[str, Any], consumo: bool = False,
              tambem: Callable[[], bool] = lambda: True, o_que: str = "") -> None:
    """Espera até 10 min, contados do fim da falha, sem tocar em nada."""
    fim = datetime.fromisoformat(relatorio["fim_falha_em"])
    lsn: str | None = None
    vistas: list[str] | None = None
    while True:
        if lsn is None:
            try:
                lsn = amb.lsn()
            except Exception:  # noqa: BLE001
                lsn = None
        faltam = pendencias(amb, lsn, consumo) if lsn else ["banco"]
        if not faltam and not tambem():
            faltam = [o_que]
        agora = amb.agora()
        if faltam != vistas:
            log.info("falta_para_normalizar", ", ".join(faltam), lsn=lsn,
                     segundos=round((agora - fim).total_seconds(), 1))
            vistas = faltam
        if not faltam:
            relatorio["recuperado_em"] = agora.isoformat()
            relatorio["segundos_ate_normalizar"] = round((agora - fim).total_seconds(), 1)
            log.info("recuperado", segundos=relatorio["segundos_ate_normalizar"])
            return
        if (agora - fim).total_seconds() > PRAZO_S:
            raise Reprovado(f"não voltou ao normal em {PRAZO_S} s; falta: {', '.join(faltam)}")
        amb.dormir(2)


# ------------------------------------------------------------------ relatório


def conferir_inicio(amb: Ambiente) -> dict[str, bool]:
    def tentar(f: Callable[[], bool]) -> bool:
        try:
            return bool(f())
        except Exception:  # noqa: BLE001
            return False

    def pipeline_normal() -> bool:
        # O slot só confirma a posição de agora alguns segundos depois: a captura tem um prazo.
        lsn = amb.lsn()
        for _ in range(ESPERA_INICIO_S // 5):
            if not (faltam := pendencias(amb, lsn, consumo=True)):
                return True
            amb.dormir(5)
        log.aviso("pipeline_fora_do_normal", ", ".join(faltam))
        return False

    return {
        "pipeline_normal": tentar(pipeline_normal),
        "monitor_saude_no_ar": tentar(lambda: amb.metrica("creditpulse_conector_ativo") == 1),
        "nenhum_simulador_ligado": tentar(lambda: not amb.simuladores()),
        "nenhum_envio_em_aberto": tentar(lambda: amb.envios_abertos() == 0),
        "nenhum_replay_pela_metade": tentar(
            lambda: not amb.metrica("creditpulse_replay_em_andamento")),
    }


def avaliar(r: Mapping[str, Any]) -> list[str]:
    """Os critérios não atendidos; vazio aprova."""
    faltas = [f"pré-condição: {n}" for n, ok in r["pre_condicoes"].items() if not ok]
    if not r["pre_condicoes"]:
        faltas.append("pré-condições não conferidas")
    if r.get("erro"):
        faltas.append(r["erro"])
    momentos = [r.get(c) for c in ("inicio", "falha_em", "fim_falha_em", "recuperado_em")]
    if None in momentos:
        faltas.append("o experimento não chegou à recuperação")
    elif [datetime.fromisoformat(m) for m in momentos] != sorted(
            datetime.fromisoformat(m) for m in momentos):
        faltas.append("horários fora de ordem")
    segundos = r.get("segundos_ate_normalizar")
    if segundos is None or segundos > PRAZO_S:
        faltas.append(f"recuperação acima de {PRAZO_S} s")
    if r.get("intervencao_manual") is not False:
        faltas.append("houve intervenção manual")
    if r.get("reconciliacao") is None or r["reconciliacao"]["diferencas"]:
        faltas.append("a reconciliação tem diferenças")
    ids = r.get("identificadores")
    if not ids or any(v["emitidos"] != v["gravados"] for v in ids.values()):
        faltas.append("identificadores emitidos e gravados diferem")
    elif {t: v["fora_do_topico"] for t, v in ids.items()} != r.get("fora_do_topico_antes"):
        faltas.append("o serving ganhou linhas que nenhum tópico tem")
    if r.get("mensagens_repetidas") != 0:
        faltas.append("mensagens repetidas no canal")
    if r["caso"] == 1:
        captura = r.get("captura") or {}
        if not captura.get("fonte_gravou"):
            faltas.append("a fonte não gravou durante a parada")
        if not captura.get("posicao_preservada"):
            faltas.append("a posição da captura mudou durante a parada")
        if captura.get("eventos_de_retrato_novos") != 0:
            faltas.append("a captura refez o retrato")
    if r["caso"] == 2:
        ponto = r.get("checkpoint_retomado") or {}
        if ponto.get("id") is None or ponto["id"] < ponto["primeiro_com_a_rajada"]:
            faltas.append("a retomada não partiu de um checkpoint com a janela aberta")
        if not (r.get("comparacao") or {}).get("ok"):
            faltas.append("o serving difere do de uma execução sem falha")
    if r["caso"] == 3 and r.get("alerta_novo") != "enviado":
        faltas.append("nenhum alerta novo foi enviado depois da volta")
    return faltas


def gravar(relatorio: dict[str, Any], pasta: Path = EVIDENCIAS) -> Path:
    from alert_relay.entrega import caminho_livre

    pasta.mkdir(parents=True, exist_ok=True)
    destino = caminho_livre(pasta / f"caos-{relatorio['caso']}.json")
    with destino.open("x", encoding="utf-8") as arquivo:
        arquivo.write(json.dumps(relatorio, ensure_ascii=False, indent=2, default=str) + "\n")
    return destino


def conferir_resultado(amb: Ambiente, relatorio: dict[str, Any]) -> None:
    """Com a fonte parada: nada perdido, nada repetido, nenhuma mensagem duas vezes."""
    esperar(amb, lambda: amb.envios_abertos() == 0, 600, "envio de todos os alertas", 5)
    relatorio["reconciliacao"] = amb.reconciliar()
    relatorio["identificadores"] = amb.identificadores()
    entrega = amb.entrega()
    relatorio["entrega"] = entrega
    relatorio["mensagens_repetidas"] = (len(entrega["mensagens_duplicadas"])
                                        + len(entrega["invariante_resumos"]["divergencias"]))


def executar(caso: int, roteiro: Callable[[Ambiente, dict[str, Any]], None], amb: Ambiente,
             pasta: Path = EVIDENCIAS) -> int:
    """0 aprovado, 1 reprovado, 2 pré-condição não atendida (nenhuma falha provocada)."""
    relatorio: dict[str, Any] = {
        "caso": caso, "inicio": amb.agora().isoformat(), "falha_em": None, "fim_falha_em": None,
        "recuperado_em": None, "pre_condicoes": conferir_inicio(amb), "checkpoint_retomado": None,
        "reinicios_automaticos": [], "segundos_ate_normalizar": None, "intervencao_manual": None,
        "reconciliacao": None, "comparacao": None, "mensagens_repetidas": None}
    if not all(relatorio["pre_condicoes"].values()):
        log.erro("pre_condicao", "nenhuma falha foi provocada", **relatorio["pre_condicoes"])
        return 2
    jids, antes = amb.jids(), amb.reinicios()
    try:
        relatorio["fora_do_topico_antes"] = {
            t: v["fora_do_topico"] for t, v in amb.identificadores().items()}
        roteiro(amb, relatorio)
    except (Exception, KeyboardInterrupt) as erro:  # noqa: BLE001  (a evidência sai de todo jeito)
        relatorio["erro"] = f"{type(erro).__name__}: {erro}"[:500]
        log.erro("experimento_interrompido", relatorio["erro"])
    finally:
        try:
            amb.parar_fonte()
        except Exception as erro:  # noqa: BLE001
            log.aviso("fonte_nao_parada", str(erro)[:300])
    relatorio["ok"] = not (faltas := avaliar(relatorio))
    relatorio["reprovado_por"] = faltas
    relatorio["jobs_antes"], relatorio["reinicios_antes"] = jids, antes
    destino = gravar(relatorio, pasta)
    log.info("experimento_concluido", caso=caso, ok=relatorio["ok"], reprovado_por=faltas,
             saida=str(destino))
    return 0 if relatorio["ok"] else 1


def registrar_reinicios(amb: Ambiente, relatorio: dict[str, Any], jids: Mapping[str, str],
                        antes: Mapping[str, int]) -> None:
    """O que o sistema religou sozinho. Um job com outro id foi submetido por alguém."""
    depois = amb.reinicios()
    relatorio["reinicios_automaticos"] = [
        {"o_que": nome, "vezes": n - antes.get(nome, 0), "visto_em": amb.agora().isoformat()}
        for nome, n in depois.items() if n > antes.get(nome, 0)]
    relatorio["intervencao_manual"] = dict(jids) != amb.jids()
