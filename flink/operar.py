"""Operação dos jobs Flink (`python -m flink.operar`).

Uso:
    python -m flink.operar up [--sem-savepoint] [--jobs validador,posicao,...]
    python -m flink.operar status [--json]
    python -m flink.operar down [--sem-savepoint] [--tolerante]

Os jobs são submetidos pela REST do jobmanager (`/jars/upload` e `/jars/<id>/run`), na ordem do
contrato. Nenhum segredo vai nos argumentos de submissão: a senha do serving e o segredo do
service principal chegam aos contêineres por variável de ambiente (docker-compose.yml).

Savepoints: dentro de uma sessão, `down` para cada job com savepoint e guarda o
caminho em `flink/.savepoints.json` (fora do Git); o `up` seguinte retoma de lá. `make down` usa
`--sem-savepoint`, apaga o arquivo e o volume: a sessão seguinte começa sem estado.

Saída: 0 sucesso, 1 falha, 2 pré-condição não atendida.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from connect.connect_api import higienizar, resumir_trace
from flink.log_json import Log

RAIZ = Path(__file__).resolve().parent
REGRAS = RAIZ / "config" / "regras.toml"
SAVEPOINTS = RAIZ / ".savepoints.json"
JAR_NA_IMAGEM = "/opt/flink/usrlib/creditpulse-flink.jar"
PACOTE = "br.creditpulse.flink"

log = Log("flink")


class PreCondicao(RuntimeError):
    pass


class ErroFlink(RuntimeError):
    pass


@dataclass(frozen=True)
class Job:
    nome: str
    classe: str
    args: tuple[str, ...] = ()


def _sql(nome: str) -> Job:
    return Job(nome, f"{PACOTE}.sql.ExecutorSql", ("--job", nome))


# Ordem de subida do contrato: validador → posicao → os que dependem deles.
CATALOGO: dict[str, Job] = {
    "validador": Job("validador", f"{PACOTE}.validador.JobValidador"),
    "posicao": Job("posicao", f"{PACOTE}.posicao.JobPosicao"),
    "carteira": _sql("carteira"),
    "velocity": _sql("velocity"),
    "concentracao": _sql("concentracao"),
    "espelho": _sql("espelho"),
    "arquivamento": _sql("arquivamento"),
    # Só com `[teste_dominio] ativo = true` em regras.toml: exercita a dlq.dominio.
    "teste_dominio": _sql("teste_dominio"),
}
ORDEM = tuple(CATALOGO)
# Os jobs que `make flink-up` sobe por padrão (contrato jobs-e-stack.md).
ATIVOS: tuple[str, ...] = (
    "validador", "posicao", "carteira", "velocity", "concentracao", "espelho", "arquivamento",
)

VARIAVEIS = ("PG_FLINK_SENHA", "ADLS_CONTA", "FLINK_SP_CLIENT_ID", "FLINK_SP_CLIENT_SECRET",
             "FLINK_SP_TENANT_ID")
SEGREDOS = ("PG_FLINK_SENHA", "FLINK_SP_CLIENT_SECRET", "FLINK_SP_CLIENT_ID", "PG_HOST",
            "PG_ADMIN_SENHA", "PG_DEBEZIUM_SENHA", "PG_SIMULADOR_SENHA")
_SP_SEGREDO = re.compile(r"(?i)(client[_.-]?secret|fs\.azure\.account\.oauth2\.client\.secret)"
                         r"(\s*[=:]\s*)([\"']?)[^\s\"',;]+")
_CONTA_ADLS = re.compile(r"(?i)\b[a-z0-9]+\.(dfs|blob)\.core\.windows\.net\b")


def texto_do_erro(corpo: str) -> str:
    """O stack trace dentro de `{"errors": [...]}` da REST, com as quebras de linha reais.

    Sem isso o resumo (`resumir_trace`) veria uma linha só e o corte esconderia o `Caused by:`.
    """
    try:
        erros = json.loads(corpo).get("errors")
    except (ValueError, AttributeError):
        return corpo
    return "\n".join(str(e) for e in erros) if isinstance(erros, list) else corpo


def higienizar_causa(texto: str, ambiente: dict[str, str] | None = None) -> str:
    """Causa raiz sem senha, host, conta ou segredo do service principal."""
    ambiente = os.environ if ambiente is None else ambiente
    valores = tuple(ambiente.get(k, "") for k in SEGREDOS)
    limpo = higienizar(resumir_trace(texto), valores)
    limpo = _SP_SEGREDO.sub(r"\1\2\3<mascarado>", limpo)
    return _CONTA_ADLS.sub("<conta-adls>", limpo)


def ordenar(nomes: Iterable[str]) -> list[str]:
    """Os jobs pedidos na ordem de subida do contrato; nome desconhecido é erro."""
    pedidos = set(nomes)
    desconhecidos = pedidos - set(CATALOGO)
    if desconhecidos:
        raise PreCondicao(f"job desconhecido: {', '.join(sorted(desconhecidos))}")
    return [n for n in ORDEM if n in pedidos]


def teste_dominio_ativo(caminho: Path = REGRAS) -> bool:
    regras = tomllib.loads(caminho.read_text(encoding="utf-8"))
    return bool(regras.get("teste_dominio", {}).get("ativo", False))


def jobs_padrao(caminho: Path = REGRAS) -> list[str]:
    jobs = list(ATIVOS)
    if teste_dominio_ativo(caminho):
        jobs.append("teste_dominio")
    return ordenar(jobs)


def corpo_submissao(job: Job, savepoint: str | None = None) -> dict[str, Any]:
    """Corpo de `/jars/<id>/run`: classe, argumentos sem segredo e o savepoint, se houver."""
    corpo: dict[str, Any] = {"entryClass": job.classe, "programArgsList": list(job.args),
                             "parallelism": 1}
    if savepoint:
        corpo["savepointPath"] = savepoint
        corpo["allowNonRestoredState"] = False
    return corpo


# ------------------------------------------------------------------ REST do jobmanager


class Flink:
    def __init__(self, url: str | None = None, timeout: float = 30) -> None:
        self.url = (url or os.environ.get("FLINK_URL", "http://127.0.0.1:8081")).rstrip("/")
        self.timeout = timeout

    def _pedir(self, metodo: str, caminho: str, corpo: Any = None,
               dados: bytes | None = None, tipo: str = "application/json") -> Any:
        if corpo is not None:
            dados = json.dumps(corpo).encode()
        pedido = urllib.request.Request(self.url + caminho, data=dados, method=metodo,
                                        headers={"Content-Type": tipo})
        try:
            with urllib.request.urlopen(pedido, timeout=self.timeout) as resposta:
                texto = resposta.read().decode()
                return json.loads(texto) if texto else None
        except urllib.error.HTTPError as erro:
            if erro.code == 404:
                return None
            corpo_erro = higienizar_causa(texto_do_erro(erro.read().decode(errors="replace")))
            raise ErroFlink(f"Flink {metodo} {caminho}: {erro.code} {corpo_erro[:1500]}") from None
        except OSError as erro:
            raise ErroFlink(
                f"jobmanager indisponível em {self.url}: rode `make streaming-up` ({erro})"
            ) from None

    def disponivel(self) -> bool:
        try:
            return self._pedir("GET", "/overview") is not None
        except ErroFlink:
            return False

    def jobs(self) -> list[dict[str, Any]]:
        """`[{"jid", "name", "state"}]` de todos os jobs conhecidos pelo jobmanager."""
        return (self._pedir("GET", "/jobs/overview") or {}).get("jobs", [])

    def enviar_jar(self, caminho: Path) -> str:
        limite = uuid.uuid4().hex
        corpo = (
            f"--{limite}\r\nContent-Disposition: form-data; name=\"jarfile\"; "
            f"filename=\"{caminho.name}\"\r\nContent-Type: application/x-java-archive\r\n\r\n"
        ).encode() + caminho.read_bytes() + f"\r\n--{limite}--\r\n".encode()
        resposta = self._pedir("POST", "/jars/upload", dados=corpo,
                               tipo=f"multipart/form-data; boundary={limite}")
        return resposta["filename"].rsplit("/", 1)[-1]

    def rodar(self, jar_id: str, corpo: dict[str, Any]) -> str:
        return self._pedir("POST", f"/jars/{jar_id}/run", corpo)["jobid"]

    def detalhe(self, jid: str) -> dict[str, Any]:
        return self._pedir("GET", f"/jobs/{jid}") or {}

    def metricas_subtarefas(self, jid: str, vid: str, nomes: Iterable[str] | None = None,
                            agregacao: str = "max") -> dict[str, float]:
        """Métricas das subtarefas de um vértice, agregadas (`max`, `sum`); sem `nomes`, a lista."""
        caminho = f"/jobs/{jid}/vertices/{vid}/subtasks/metrics"
        if nomes is None:
            return {m["id"]: 0.0 for m in self._pedir("GET", caminho) or []}
        nomes = list(nomes)
        if not nomes:
            return {}
        consulta = urllib.parse.quote(",".join(nomes), safe=",")
        bruto = self._pedir("GET", f"{caminho}?get={consulta}&agg={agregacao}") or []
        return {m["id"]: float(m[agregacao]) for m in bruto if m.get(agregacao) is not None}

    def taskmanagers(self) -> list[str]:
        """Ids dos TaskManagers registrados; o id muda quando o processo é outro."""
        resposta = self._pedir("GET", "/taskmanagers") or {}
        return [t["id"] for t in resposta.get("taskmanagers", [])]

    def metricas_taskmanager(self, tm: str, nomes: Iterable[str]) -> dict[str, float]:
        consulta = urllib.parse.quote(",".join(nomes), safe=",")
        caminho = f"/taskmanagers/{urllib.parse.quote(tm, safe='')}/metrics?get={consulta}"
        return {m["id"]: float(m["value"]) for m in self._pedir("GET", caminho) or []}

    def watermarks(self, jid: str, vid: str) -> list[int | None]:
        """Watermark de cada subtarefa, em ms; None se ela ainda não tem um."""
        bruto = self._pedir("GET", f"/jobs/{jid}/vertices/{vid}/watermarks") or []
        valores = {int(m["id"].split(".", 1)[0]): int(m["value"]) for m in bruto}
        return [v if v > -(2**63) else None for _, v in sorted(valores.items())]

    def causa_raiz(self, jid: str) -> str:
        excecoes = self._pedir("GET", f"/jobs/{jid}/exceptions") or {}
        historico = excecoes.get("exceptionHistory", {}).get("entries", [])
        bruto = historico[0].get("stacktrace", "") if historico else excecoes.get(
            "root-exception", "")
        return higienizar_causa(bruto or "sem causa registrada")[:1500]

    def ultimo_checkpoint(self, jid: str) -> dict[str, Any] | None:
        dados = self._pedir("GET", f"/jobs/{jid}/checkpoints") or {}
        ultimo = (dados.get("latest") or {}).get("completed")
        if not ultimo:
            return None
        return {"id": ultimo.get("id"), "fim_ms": ultimo.get("latest_ack_timestamp"),
                "duracao_ms": ultimo.get("end_to_end_duration")}

    def pendentes(self, jid: str) -> int | None:
        """Soma do `pendingRecords` das fontes Kafka do job: o que ainda não foi lido.

        O offset do grupo de consumo só é commitado quando um checkpoint termina, então o atraso
        por grupo inclui até um intervalo de checkpoint de tráfego já processado. Esta é a
        métrica do próprio leitor, sem essa defasagem.
        """
        total, achou = 0, False
        for v in self.detalhe(jid).get("vertices", []):
            if not v.get("name", "").startswith("Source"):
                continue
            base = f"/jobs/{jid}/vertices/{v['id']}/metrics"
            ids = [m["id"] for m in self._pedir("GET", base) or []
                   if m["id"].endswith(".pendingRecords")]
            if not ids:
                continue
            for m in self._pedir("GET", f"{base}?get={','.join(ids)}") or []:
                try:
                    total += int(float(m["value"]))
                    achou = True
                except (KeyError, ValueError):
                    pass
        return total if achou else None

    def parar_com_savepoint(self, jid: str, timeout_s: float = 180) -> str:
        gatilho = self._pedir("POST", f"/jobs/{jid}/stop", {"drain": False})["request-id"]
        return self.esperar_savepoint(jid, gatilho, timeout_s)

    def pedir_savepoint(self, jid: str) -> str:
        """Pede um savepoint com o job no ar; o caminho vem de `esperar_savepoint`."""
        return self._pedir("POST", f"/jobs/{jid}/savepoints", {"cancel-job": False})["request-id"]

    def esperar_savepoint(self, jid: str, gatilho: str, timeout_s: float = 180) -> str:
        limite = time.monotonic() + timeout_s
        while time.monotonic() < limite:
            estado = self._pedir("GET", f"/jobs/{jid}/savepoints/{gatilho}") or {}
            if estado.get("status", {}).get("id") == "COMPLETED":
                operacao = estado.get("operation", {})
                if "location" in operacao:
                    return operacao["location"]
                raise ErroFlink(higienizar_causa(json.dumps(operacao.get("failure-cause", {}))))
            time.sleep(2)
        raise ErroFlink(f"savepoint do job {jid} não terminou em {timeout_s:.0f} s")

    def cancelar(self, jid: str) -> None:
        self._pedir("PATCH", f"/jobs/{jid}?mode=cancel")


def ativos(flink: Flink) -> dict[str, dict[str, Any]]:
    """Jobs em execução por nome (um job terminado com o mesmo nome não conta)."""
    vivos = ("CREATED", "INITIALIZING", "RUNNING", "RESTARTING")
    return {j["name"]: j for j in flink.jobs() if j.get("state") in vivos}


def esperar_rodando(flink: Flink, jid: str, timeout_s: float = 180) -> None:
    """Espera o job em RUNNING com cada operador em RUNNING ou FINISHED; FAILED vira erro.

    Uma fonte limitada (o `VALUES` dos segmentos do `concentracao`) termina logo depois de subir
    e fica FINISHED com o job ainda RUNNING: exigir todos em RUNNING nunca terminaria a espera.
    """
    limite = time.monotonic() + timeout_s
    while time.monotonic() < limite:
        detalhe = flink.detalhe(jid)
        estado = detalhe.get("state")
        if estado in ("FAILED", "CANCELED", "FINISHED"):
            raise ErroFlink(flink.causa_raiz(jid))
        vertices = detalhe.get("vertices", [])
        status = [v.get("status") for v in vertices]
        if estado == "RUNNING" and "RUNNING" in status and all(
                s in ("RUNNING", "FINISHED") for s in status):
            return
        time.sleep(2)
    raise ErroFlink(f"job {jid} não chegou a RUNNING em {timeout_s:.0f} s")


# ------------------------------------------------------------------ pré-condições


def conferir_variaveis(ambiente: dict[str, str] | None = None) -> None:
    ambiente = os.environ if ambiente is None else ambiente
    faltando = [v for v in VARIAVEIS if not ambiente.get(v)]
    # Na integração local, o arquivamento grava em disco (`ARQUIVO_URI`), sem ADLS nem SP.
    if ambiente.get("ARQUIVO_URI"):
        faltando = [v for v in faltando if v == "PG_FLINK_SENHA"]
    if faltando:
        raise PreCondicao(f"variáveis ausentes no .env: {', '.join(faltando)}; rode `make env`")


def conferir_conector() -> None:
    from connect.connect_api import Connect, ErroConnect

    try:
        estado = Connect().estado()
    except ErroConnect as erro:
        raise PreCondicao(str(erro)) from None
    if not estado or estado["conector"] != "RUNNING":
        raise PreCondicao("conector creditpulse-cdc não está RUNNING: rode `make cdc-up`")


def conferir_serving() -> None:
    from db.conexao import PreCondicao as PreCondicaoDb
    from db.conexao import dsn_admin_serving
    from db.migrar import PASTA_SERVING, status

    try:
        linhas = status(dsn_admin_serving(), PASTA_SERVING)
    except PreCondicaoDb as erro:
        raise PreCondicao(str(erro)) from None
    pendentes = [f"S{m['versao']:03d}" for m in linhas if m["situacao"] != "aplicada"]
    if pendentes:
        raise PreCondicao(f"migrações do serving pendentes ({', '.join(pendentes)}): "
                          "rode `make migrate`")


def preparar_kafka() -> None:
    """Tópicos novos (connect/topicos.toml) e contratos `valido.*`/`interno.*` no registro."""
    from connect import topicos
    from contracts.__main__ import registrar
    from contracts.registro import Registro

    plano = topicos.sincronizar(topicos.admin_padrao(), topicos.carregar())
    if plano.erros:
        raise ErroFlink(f"tópicos com erro: {plano.erros}")
    registrar(Registro(None))


def copiar_jar_da_imagem(destino: Path) -> Path:
    """O jar está dentro da imagem; o `docker compose cp` o traz para o upload pela REST."""
    arquivo = destino / "creditpulse-flink.jar"
    subprocess.run(["docker", "compose", "cp", f"jobmanager:{JAR_NA_IMAGEM}", str(arquivo)],
                   check=True, capture_output=True)
    return arquivo


# ------------------------------------------------------------------ savepoints da sessão


def ler_savepoints(caminho: Path | None = None) -> dict[str, str]:
    caminho = caminho or SAVEPOINTS
    if not caminho.exists():
        return {}
    return json.loads(caminho.read_text(encoding="utf-8"))


def gravar_savepoints(dados: dict[str, str], caminho: Path | None = None) -> None:
    caminho = caminho or SAVEPOINTS
    if dados:
        caminho.write_text(json.dumps(dados, indent=2, sort_keys=True), encoding="utf-8")
    elif caminho.exists():
        caminho.unlink()


# ------------------------------------------------------------------ subcomandos


def submeter(flink: Flink, jobs: list[str], jar: Callable[[], Path],
             savepoints: dict[str, str], esperar: Callable[[Flink, str], None] = esperar_rodando,
             ) -> int:
    """Submete os jobs na ordem; para no primeiro que falha (os seguintes dependem dele)."""
    rodando = ativos(flink)
    pendentes = [n for n in ordenar(jobs) if n not in rodando]
    for nome in jobs:
        if nome in rodando:
            log.info("job_ja_rodando", job=nome, id=rodando[nome]["jid"])
    if not pendentes:
        log.info("jobs_prontos", jobs=ordenar(jobs))
        return 0
    jar_id = flink.enviar_jar(jar())
    for nome in pendentes:
        savepoint = savepoints.get(nome)
        jid = flink.rodar(jar_id, corpo_submissao(CATALOGO[nome], savepoint))
        log.info("job_submetido", job=nome, id=jid)
        if savepoint:
            log.info("job_retomado", job=nome, id=jid, savepoint=savepoint)
        try:
            esperar(flink, jid)
        except ErroFlink as erro:
            log.erro("job_falhou", job=nome, id=jid, causa=str(erro))
            return 1
    log.info("jobs_prontos", jobs=ordenar(jobs))
    return 0


def up(jobs: list[str] | None, sem_savepoint: bool, flink: Flink | None = None) -> int:
    conferir_variaveis()
    conferir_conector()
    conferir_serving()
    preparar_kafka()
    subprocess.run(["docker", "compose", "--profile", "streaming", "up", "-d", "--wait",
                    "jobmanager", "taskmanager"], check=True)
    flink = flink or Flink()
    savepoints = {} if sem_savepoint else ler_savepoints()
    with tempfile.TemporaryDirectory() as pasta:
        codigo = submeter(flink, jobs or jobs_padrao(), lambda: copiar_jar_da_imagem(Path(pasta)),
                          savepoints)
    if codigo == 0:
        gravar_savepoints({})
    return codigo


# Resíduo que pode ser só de marcadores de transação (ADR 012, decisão 19). Acima dele, o atraso
# é sempre real e não se lê nada para conferir.
RESIDUO_MARCADORES = 10


def atraso_da_particao(comitado: int, alto: int, ha_registro: Callable[[], bool]) -> int:
    """Mensagens ainda não lidas de uma partição, sem contar os marcadores de transação.

    Num tópico transacional (os sinks EXACTLY_ONCE), cada commit grava um marcador no fim da
    partição. O Flink confirma o offset do último registro + 1, então os marcadores do fim nunca
    contam como lidos, e `alto - comitado` fica acima de zero sem nada para ler. Um resíduo pequeno
    só conta se `ha_registro()` achar um registro legível (`read_committed`) a partir de
    `comitado`.
    """
    residuo = max(alto - comitado, 0)
    if 0 < residuo <= RESIDUO_MARCADORES and not ha_registro():
        return 0
    return residuo


def _ha_registro(consumidor: Any, topico: str, particao: int, offset: int,
                 timeout_s: float = 10) -> bool:
    """Lê a partir de `offset` até achar um registro (True) ou o fim da partição (False)."""
    from confluent_kafka import KafkaError, TopicPartition

    consumidor.assign([TopicPartition(topico, particao, offset)])
    limite = time.monotonic() + timeout_s
    try:
        while time.monotonic() < limite:
            msg = consumidor.poll(1)
            if msg is None:
                continue
            if msg.error() is None:
                return True
            if msg.error().code() == KafkaError._PARTITION_EOF:
                return False
        return True  # sem resposta: na dúvida, o atraso é real
    finally:
        consumidor.unassign()


def atraso_por_grupo(grupos: Iterable[str],
                     fim: Callable[[str, int, int], int] = lambda _topico, _particao, alto: alto,
                     ) -> dict[str, int | None]:
    """Mensagens ainda não lidas por grupo de consumo `flink-<job>`.

    `fim(topico, particao, alto)` diz até que offset contar; por padrão, até o fim da partição.
    """
    from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition

    from connect.topicos import admin_padrao

    admin = admin_padrao()
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092")
    consumidor = Consumer({"bootstrap.servers": bootstrap, "group.id": "flink-operar-status",
                           "enable.auto.commit": False})
    # Só lê (nunca confirma offset), com read_committed: os marcadores e as transações abortadas
    # não aparecem como registro.
    leitor = Consumer({"bootstrap.servers": bootstrap, "group.id": "flink-operar-status",
                       "enable.auto.commit": False, "isolation.level": "read_committed",
                       "enable.partition.eof": True})
    saida: dict[str, int | None] = {}
    try:
        for grupo in grupos:
            try:
                futuro = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(grupo)])
                particoes = futuro[grupo].result(timeout=15).topic_partitions
            except Exception:
                saida[grupo] = None
                continue
            total = 0
            for tp in particoes:
                if tp.offset < 0:
                    continue
                _, alto = consumidor.get_watermark_offsets(TopicPartition(tp.topic, tp.partition),
                                                           timeout=10)
                total += atraso_da_particao(
                    tp.offset, fim(tp.topic, tp.partition, alto),
                    lambda tp=tp: _ha_registro(leitor, tp.topic, tp.partition, tp.offset))
            saida[grupo] = total
    finally:
        consumidor.close()
        leitor.close()
    return saida


def mensagens_dlq() -> dict[str, int]:
    from confluent_kafka import Consumer, TopicPartition

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092")
    consumidor = Consumer({"bootstrap.servers": bootstrap, "group.id": "flink-operar-status"})
    saida = {}
    try:
        for topico in ("dlq.cdc", "dlq.dominio"):
            meta = consumidor.list_topics(topico, timeout=10).topics.get(topico)
            total = 0
            for particao in (meta.partitions if meta else {}):
                baixo, alto = consumidor.get_watermark_offsets(TopicPartition(topico, particao),
                                                               timeout=10)
                total += alto - baixo
            saida[topico] = total
    finally:
        consumidor.close()
    return saida


def status(flink: Flink, como_json: bool = False) -> int:
    if not flink.disponivel():
        log.aviso("jobmanager_ausente", "rode `make streaming-up`")
        return 1
    rodando = ativos(flink)
    # Um job que esgotou as tentativas de reinício fica FAILED: mostra o estado e a causa raiz.
    falhos = {j["name"]: j for j in flink.jobs() if j.get("state") == "FAILED"}
    jobs = []
    for nome in ORDEM:
        info = rodando.get(nome)
        if info is None and nome not in ATIVOS:
            continue
        falho = falhos.get(nome) if info is None else None
        item: dict[str, Any] = {
            "job": nome,
            "estado": info["state"] if info else ("FAILED" if falho else "AUSENTE"),
            "id": info["jid"] if info else (falho["jid"] if falho else None),
            "ultimo_checkpoint": flink.ultimo_checkpoint(info["jid"]) if info else None,
        }
        if falho or (info and info["state"] == "RESTARTING"):
            item["causa"] = flink.causa_raiz(item["id"])
        jobs.append(item)
    try:
        atraso = atraso_por_grupo(f"flink-{j['job']}" for j in jobs)
        dlq = mensagens_dlq()
    except Exception as erro:  # o estado dos jobs vale mesmo sem o broker
        log.aviso("kafka_indisponivel", higienizar_causa(str(erro))[:300])
        atraso, dlq = {}, {}
    for j in jobs:
        j["atraso_mensagens"] = atraso.get(f"flink-{j['job']}")
        j["pendentes_fonte"] = flink.pendentes(j["id"]) if j["estado"] == "RUNNING" else None
    saida = {"jobs": jobs, "dlq": dlq}
    if como_json:
        print(json.dumps(saida, indent=2, ensure_ascii=False))
    else:
        for j in jobs:
            print(f"{j['job']:<14} {j['estado']:<10} atraso={j['atraso_mensagens']} "
                  f"pendentes={j['pendentes_fonte']} "
                  f"checkpoint={(j['ultimo_checkpoint'] or {}).get('id')}")
            if j.get("causa"):
                print(f"  causa: {j['causa']}")
        print(f"dlq: {dlq}")
    return 0 if all(j["estado"] == "RUNNING" for j in jobs) else 1


def down(flink: Flink, sem_savepoint: bool, tolerante: bool = False) -> int:
    if not flink.disponivel():
        if sem_savepoint:
            gravar_savepoints({})
        if tolerante:
            log.aviso("jobmanager_ausente", "nada a parar")
            return 0
        raise ErroFlink("jobmanager indisponível")
    savepoints = {} if sem_savepoint else ler_savepoints()
    # Para na ordem inversa: os consumidores antes dos produtores.
    rodando = ativos(flink)
    codigo = 0
    for nome in reversed([n for n in ORDEM if n in rodando] +
                         [n for n in rodando if n not in CATALOGO]):
        jid = rodando[nome]["jid"]
        try:
            if sem_savepoint:
                flink.cancelar(jid)
                log.info("job_cancelado", job=nome, id=jid)
            else:
                savepoints[nome] = flink.parar_com_savepoint(jid)
                log.info("job_parado", job=nome, id=jid, savepoint=savepoints[nome])
        except ErroFlink as erro:
            log.erro("job_nao_parado", job=nome, id=jid, causa=str(erro))
            codigo = 1
    gravar_savepoints(savepoints)
    return 0 if tolerante else codigo


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m flink.operar")
    sub = parser.add_subparsers(dest="comando", required=True)
    p_up = sub.add_parser("up")
    p_up.add_argument("--sem-savepoint", action="store_true")
    p_up.add_argument("--jobs", help="lista separada por vírgula (padrão: os jobs ativos)")
    p_status = sub.add_parser("status")
    p_status.add_argument("--json", action="store_true")
    p_down = sub.add_parser("down")
    p_down.add_argument("--sem-savepoint", action="store_true")
    p_down.add_argument("--tolerante", action="store_true")
    args = parser.parse_args(argv)

    try:
        if args.comando == "up":
            jobs = [j.strip() for j in args.jobs.split(",") if j.strip()] if args.jobs else None
            return up(jobs, args.sem_savepoint)
        if args.comando == "status":
            return status(Flink(), args.json)
        return down(Flink(), args.sem_savepoint, args.tolerante)
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except (ErroFlink, subprocess.CalledProcessError) as erro:
        log.erro(f"{args.comando}_falhou", higienizar_causa(str(erro))[:800])
        return 1
    except Exception as erro:
        log.erro(f"{args.comando}_falhou", higienizar_causa(f"{type(erro).__name__}: {erro}")[:800])
        return 1


if __name__ == "__main__":
    sys.exit(main())
