"""Recarga dos jobs no mesmo TaskManager, para achar vazamento de classes.

Uso: python -m flink.recarga [--vezes 5] [--estabilizar-s 20] [--saida ARQUIVO]

A primeira carga é a que já está no ar. Cada recarga para os sete jobs com savepoint e sobe de
volta. Depois de cada carga, com os jobs estáveis, registra o processo do TaskManager (PID no host,
início e id no jobmanager), o Metaspace usado e as classes carregadas.

Classes de um job encerrado só saem da memória numa coleta completa. Sem ela, o número mistura lixo
ainda não coletado com vazamento; por isso a medição pede uma coleta antes, com o `jcmd`. A imagem
do Flink só tem o JRE, então o comando copia o JDK para o contêiner em execução: o `jcmd` fala
com a JVM por um socket em `/tmp`, que outro contêiner no mesmo espaço de processos não alcança. O
relatório diz, em `coleta_forcada`, se ela funcionou.

O Flink guarda por 5 minutos as classes que gera para os jobs SQL, num cache do próprio processo.
Uma recarga antes disso empilha gerações que ainda vão vencer, e o número parece vazamento. Por isso
cada carga fica no ar por `IDADE_MINIMA_S` antes da seguinte: cinco recargas levam uns 30 minutos.

Um job encerrado pode levar alguns segundos para soltar as últimas threads, e com elas as classes. A
medição repete a coleta por 90 s em toda carga, mesmo quando já sobra um carregador de classes por
job: parar antes comparava uma carga recém-feita com outra já assentada, e a diferença parecia
acúmulo. Um vazamento não passa com o tempo: ele continua contado em `carregadores` e no Metaspace.

Reprova se o processo mudar, se algum job não voltar ou se a última carga passar de 5% acima da
segunda, em Metaspace ou em classes. O critério pede pelo menos cinco recargas: com menos, o
relatório sai, mas não aprova.

Saída: 0 aprovado, 1 reprovado, 2 pré-condição (nada foi alterado).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from flink import operar
from flink.log_json import Log

RAIZ = Path(__file__).resolve().parent.parent
SAIDA = RAIZ / "docs" / "evidencias" / "fase-5" / "metaspace.json"
MINIMO_RECARGAS = 5
FOLGA = 0.05
IMAGEM_JDK = "maven:3.9-eclipse-temurin-17"  # a mesma do build do jar
JDK_NA_IMAGEM = "/opt/java/openjdk"
JDK_NO_CONTEINER = "/opt/jdk"
# O jobmanager só busca as métricas de novo depois de 10 s (metrics.fetcher.update-interval), e a
# leitura que dispara a busca ainda devolve o valor antigo.
ESPERA_METRICA_S = 11
ESPERA_CARREGADORES_S = 90
IDADE_MINIMA_S = 320  # os 5 min do cache de classes geradas do Flink, com folga
METRICAS = {
    "metaspace_bytes": "Status.JVM.Memory.Metaspace.Used",
    "metaspace_max_bytes": "Status.JVM.Memory.Metaspace.Max",
    "carregadas": "Status.JVM.ClassLoader.ClassesLoaded",
    "descarregadas": "Status.JVM.ClassLoader.ClassesUnloaded",
}

log = Log("flink")


# ------------------------------------------------------------------ medição


def _docker(*args: str, timeout: float = 60) -> str:
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True,
                          timeout=timeout).stdout.strip()


def conteiner_taskmanager() -> str:
    ids = _docker("compose", "--profile", "streaming", "ps", "-q", "taskmanager").split()
    if len(ids) != 1:
        raise operar.PreCondicao("o TaskManager não está no ar: rode `make streaming-up`")
    return ids[0]


def processo() -> dict[str, Any]:
    pid, inicio = _docker("inspect", "-f", "{{.State.Pid}} {{.State.StartedAt}}",
                          conteiner_taskmanager()).split()
    return {"pid": int(pid), "inicio_processo": inicio}


def jcmd(*args: str) -> str:
    """`jcmd` na JVM do TaskManager; na primeira vez, copia o JDK para dentro do contêiner."""
    conteiner = conteiner_taskmanager()
    try:
        _docker("exec", conteiner, "test", "-x", f"{JDK_NO_CONTEINER}/bin/jcmd")
    except subprocess.CalledProcessError:
        origem = _docker("create", IMAGEM_JDK, timeout=300)  # criado, nunca iniciado
        try:
            with tempfile.TemporaryDirectory() as pasta:
                _docker("cp", f"{origem}:{JDK_NA_IMAGEM}", f"{pasta}/jdk", timeout=300)
                _docker("cp", f"{pasta}/jdk", f"{conteiner}:{JDK_NO_CONTEINER}", timeout=300)
        finally:
            _docker("rm", origem)
    # A JVM só aceita o pedido de um processo com o mesmo usuário que ela.
    dono = _docker("exec", conteiner, "stat", "-c", "%u:%g", "/proc/1")
    return _docker("exec", "--user", dono, conteiner, f"{JDK_NO_CONTEINER}/bin/jcmd", "1", *args,
                   timeout=300)


def forcar_coleta() -> bool:
    """Coleta completa na JVM do TaskManager; False se o `jcmd` não conseguir (só avisa)."""
    try:
        jcmd("GC.run")
        return True
    except (subprocess.SubprocessError, OSError, operar.PreCondicao) as erro:
        log.aviso("coleta_nao_forcada", type(erro).__name__)
        return False


def contar_carregadores() -> int:
    """Carregadores de classes de jobs ainda vivos na JVM do TaskManager."""
    return jcmd("VM.classloader_stats").count("ChildFirstClassLoader")


def coletar(dormir: Callable[[float], None] = time.sleep,
            relogio: Callable[[], float] = time.monotonic) -> dict[str, Any]:
    """Coleta completa, repetida pelo mesmo tempo em toda carga."""
    inicio = relogio()
    vistos: list[int] = []
    while forcar_coleta():
        try:
            vistos.append(contar_carregadores())
        except (subprocess.SubprocessError, OSError, operar.PreCondicao) as erro:
            log.aviso("carregadores_nao_contados", type(erro).__name__)
            break
        if relogio() - inicio >= ESPERA_CARREGADORES_S:
            return {"coleta_forcada": True, "carregadores": vistos}
        dormir(5)
    return {"coleta_forcada": bool(vistos), "carregadores": vistos}


def ler_memoria(flink: Any, dormir: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    tms = flink.taskmanagers()
    if len(tms) != 1:
        raise operar.ErroFlink(f"esperava 1 TaskManager registrado, há {len(tms)}")
    flink.metricas_taskmanager(tms[0], METRICAS.values())
    dormir(ESPERA_METRICA_S)
    bruto = flink.metricas_taskmanager(tms[0], METRICAS.values())
    faltando = [m for m in METRICAS.values() if m not in bruto]
    if faltando:
        raise operar.ErroFlink(f"métricas ausentes no TaskManager: {', '.join(faltando)}")
    v = {nome: int(bruto[m]) for nome, m in METRICAS.items()}
    return {"taskmanager": tms[0], "metaspace_bytes": v["metaspace_bytes"],
            "metaspace_max_bytes": v["metaspace_max_bytes"],
            "classes": v["carregadas"] - v["descarregadas"]}


def medir(flink: Any, carga: int, estabilizar_s: float) -> dict[str, Any]:
    time.sleep(estabilizar_s)
    coleta = coletar()
    rodando = operar.ativos(flink)
    registro = {
        "carga": carga, "medido_em": datetime.now(UTC).isoformat(timespec="seconds"),
        **processo(), **ler_memoria(flink), **coleta,
        "jobs_rodando": sorted(n for n in operar.ATIVOS
                               if rodando.get(n, {}).get("state") == "RUNNING"),
    }
    log.info("carga_medida", carga=carga, pid=registro["pid"],
             metaspace_bytes=registro["metaspace_bytes"], classes=registro["classes"],
             carregadores=registro["carregadores"])
    return registro


# ------------------------------------------------------------------ critério (puro)


def avaliar(cargas: list[dict[str, Any]], vezes: int, erro: str | None = None) -> dict[str, Any]:
    """Aprova ou lista os motivos da reprovação. `cargas[1]` é a segunda carga, a referência."""
    motivos = [] if erro is None else [erro]
    recargas = max(len(cargas) - 1, 0)
    if recargas < vezes:
        motivos.append(f"só {recargas} de {vezes} recargas terminaram")
    if vezes < MINIMO_RECARGAS:
        motivos.append(f"o critério pede pelo menos {MINIMO_RECARGAS} recargas")
    if len({(c["pid"], c["inicio_processo"], c["taskmanager"]) for c in cargas}) > 1:
        motivos.append("o processo do TaskManager mudou")
    for c in cargas:
        faltam = sorted(set(operar.ATIVOS) - set(c["jobs_rodando"]))
        if faltam:
            motivos.append(f"carga {c['carga']}: jobs fora de RUNNING: {', '.join(faltam)}")
    variacao = {}
    if len(cargas) >= 2:
        for campo in ("metaspace_bytes", "classes"):
            variacao[campo] = round(cargas[-1][campo] / cargas[1][campo] - 1, 4)
            if cargas[-1][campo] > cargas[1][campo] * (1 + FOLGA):
                motivos.append(f"{campo}: {variacao[campo]:+.1%} da segunda para a última carga")
    return {"recargas": recargas, "variacao_sobre_a_segunda": variacao, "motivos": motivos,
            "ok": not motivos}


# ------------------------------------------------------------------ execução


def recarregar(flink: Any) -> None:
    if operar.down(flink, sem_savepoint=False) != 0:
        raise operar.ErroFlink("um job não parou com savepoint")
    if operar.up(None, sem_savepoint=False, flink=flink) != 0:
        raise operar.ErroFlink("um job não voltou")


def executar(flink: Any, vezes: int, estabilizar_s: float) -> dict[str, Any]:
    rodando = operar.ativos(flink) if flink.disponivel() else {}
    faltam = [n for n in operar.ATIVOS if rodando.get(n, {}).get("state") != "RUNNING"]
    if faltam:
        raise operar.PreCondicao(f"jobs fora de RUNNING ({', '.join(faltam)}): "
                                 "rode `make streaming-up`")
    processo()  # confere o contêiner antes de mexer nos jobs
    cargas: list[dict[str, Any]] = []
    erro = None
    try:
        no_ar_desde = time.monotonic()
        cargas.append(medir(flink, 1, estabilizar_s))
        for n in range(vezes):
            time.sleep(max(0.0, no_ar_desde + IDADE_MINIMA_S - time.monotonic()))
            inicio = time.monotonic()
            recarregar(flink)
            no_ar_desde = time.monotonic()
            duracao = round(no_ar_desde - inicio, 1)
            cargas.append({**medir(flink, n + 2, estabilizar_s), "recarga_s": duracao})
    except (operar.ErroFlink, operar.PreCondicao, subprocess.SubprocessError) as e:
        # Uma queda no meio é resultado, não falha do comando: o relatório sai com o que houve.
        erro = f"carga {len(cargas) + 1}: {operar.higienizar_causa(str(e))[:500]}"
        log.erro("recarga_interrompida", erro)
    return {"vezes": vezes, "folga": FOLGA, "cargas": cargas, **avaliar(cargas, vezes, erro)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m flink.recarga")
    parser.add_argument("--vezes", type=int, default=MINIMO_RECARGAS)
    parser.add_argument("--estabilizar-s", type=float, default=20)
    parser.add_argument("--saida", type=Path, default=SAIDA)
    args = parser.parse_args(argv)
    try:
        if args.vezes < 1:
            raise operar.PreCondicao("VEZES precisa ser pelo menos 1")
        if args.saida.exists():
            raise operar.PreCondicao(f"{args.saida} já existe; escolha outro nome em SAIDA")
        resultado = executar(operar.Flink(), args.vezes, args.estabilizar_s)
    except operar.PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except (operar.ErroFlink, OSError, subprocess.SubprocessError) as erro:
        log.erro("recarga_falhou", operar.higienizar_causa(str(erro))[:500])
        return 1
    texto = json.dumps(resultado, indent=2, ensure_ascii=False)
    args.saida.parent.mkdir(parents=True, exist_ok=True)
    args.saida.write_text(texto + "\n", encoding="utf-8")
    print(texto)
    log.info("recarga_concluida", ok=resultado["ok"], motivos=resultado["motivos"])
    return 0 if resultado["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
