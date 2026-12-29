"""Pagamento isolado: quanto demora um único pagamento depois de um período sem tráfego.

Uso: python -m flink.pagamento_isolado [--contrato ID] [--limite-min 25] [--saida ARQUIVO]

Com o simulador parado e pelo menos 20 min sem nenhuma gravação, paga uma parcela e acompanha o
evento até as três tabelas gravadas por jobs diferentes: `posicao_contrato` (`posicao`),
`posicao_carteira` (`carteira`) e `transicao_faixa` (`espelho`). Para passar pelos três com um só
commit, o pagamento quita a parcela mais antiga de um contrato em atraso, o que muda a faixa dele.
Sem `--contrato`, o comando escolhe um.

A demora é a diferença entre o `atualizado_em` do contrato no `oltp` e o horário da linha no
`serving`: os dois vêm do relógio do Postgres. A chegada aos tópicos usa o relógio desta máquina.
Enquanto espera, o relatório guarda onde o evento está parado:

- as conexões do TaskManager com o banco, lidas de `/proc/net/tcp*` no contêiner (bytes sem
  confirmação e retransmissões, sem endereço);
- o watermark por subtarefa dos três jobs;
- os erros de gravação no log do TaskManager.

Saída: 0 se as três tabelas receberam o pagamento em até 60 s, 1 se não, 2 pré-condição (nada foi
gravado).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from flink import operar
from flink.log_json import Log
from flink.recarga import conteiner_taskmanager

RAIZ = Path(__file__).resolve().parent.parent
SAIDA = RAIZ / "docs" / "evidencias" / "fase-5" / "pagamento-isolado.json"
SILENCIO_MIN_S = 20 * 60
LIMITE_S = 60
PASSO_S = 5
PASSO_ESTADO_S = 30  # sockets e watermarks: uma amostra a cada 30 s basta para mostrar a espera
PORTA_BANCO = 5432
JOBS = ("posicao", "carteira", "espelho")
DESTINOS = {"posicao": "posicao_contrato", "carteira": "posicao_carteira",
            "espelho": "transicao_faixa"}
TOPICOS = ("valido.core.parcela", "valido.core.contrato", "interno.posicao_contrato",
           "credito.contrato.faixa_atraso.v1")

log = Log("flink")


# ------------------------------------------------------------------ pré-condições (puro)


def conferir_silencio(agora: datetime, marcos: Mapping[str, datetime | None],
                      minimo_s: float = SILENCIO_MIN_S) -> dict[str, float]:
    """Segundos desde cada marco (última gravação, início dos jobs); recusa se algum é recente."""
    parado = {nome: round((agora - m).total_seconds(), 1) for nome, m in marcos.items()
              if m is not None}
    if not parado:
        raise operar.PreCondicao("não há dados: rode `make seed` e `make streaming-up`")
    nome, menor = min(parado.items(), key=lambda par: par[1])
    if menor < minimo_s:
        raise operar.PreCondicao(
            f"simulador ligado ou parado há pouco: {nome} mudou há {menor:.0f} s, e o teste pede "
            f"{minimo_s / 60:.0f} min sem tráfego")
    return parado


def faixa(dias: int) -> str:
    for teto, nome in ((0, "em_dia"), (30, "1_30"), (60, "31_60"), (90, "61_90")):
        if dias <= teto:
            return nome
    return "mais_90"


def muda_de_faixa(dia: date, vencida: date, proxima: date, carencia_dias: int) -> bool:
    """Se quitar a parcela mais antiga muda a faixa, sem disputar a parcela com o simulador.

    O simulador só paga parcelas vencidas há até `carencia_dias`: acima disso, a parcela é deste
    comando, e religar o simulador depois não a paga de novo.
    """
    dias = (dia - vencida).days
    return dias > carencia_dias and faixa(dias) != faixa((dia - proxima).days)


# ------------------------------------------------------------------ estado das conexões (puro)


def ler_sockets(texto: str, porta: int = PORTA_BANCO) -> list[dict[str, Any]]:
    """Conexões com o banco em `/proc/net/tcp` e `tcp6`, sem os endereços."""
    conexoes = []
    for linha in texto.splitlines():
        campos = linha.split()
        if len(campos) < 10 or not campos[0].endswith(":") or ":" not in campos[2]:
            continue
        if int(campos[2].rsplit(":", 1)[1], 16) != porta:
            continue
        conexoes.append({
            "porta_local": int(campos[1].rsplit(":", 1)[1], 16),
            "estabelecida": campos[3] == "01",
            "bytes_sem_confirmacao": int(campos[4].split(":")[0], 16),
            "retransmissoes": int(campos[6], 16),
        })
    return sorted(conexoes, key=lambda c: c["porta_local"])


def erros_de_gravacao(texto: str) -> list[dict[str, str]]:
    """Erros de JDBC no log JSON do TaskManager: horário e causa, sem host nem senha."""
    achados = []
    for linha in texto.splitlines():
        try:
            registro = json.loads(linha[linha.index("{"):])
        except ValueError:
            continue
        causa = str(registro.get("error.message") or "")
        mensagem = str(registro.get("message") or "")
        if registro.get("log.level") not in ("ERROR", "WARN") or not any(
                trecho in f"{mensagem} {causa}" for trecho in ("JDBC", "I/O error", "backend")):
            continue
        achados.append({"em": str(registro.get("@timestamp")),
                        "mensagem": operar.higienizar_causa(mensagem)[:200],
                        "causa": operar.higienizar_causa(causa)[:200]})
    return achados


# ------------------------------------------------------------------ critério (puro)


def avaliar(commit_em: datetime, chegadas: Mapping[str, datetime | None],
            limite_s: float = LIMITE_S) -> dict[str, Any]:
    """Demora por job; aprova só com as três tabelas gravadas dentro do limite."""
    demora = {job: None if chegadas.get(job) is None
              else round((chegadas[job] - commit_em).total_seconds(), 3) for job in JOBS}
    motivos = [f"{job}: não chegou a serving.{DESTINOS[job]}" if s is None
               else f"{job}: {s:.1f} s, acima de {limite_s:.0f} s"
               for job, s in demora.items() if s is None or s > limite_s]
    return {"demora_s": demora, "limite_s": limite_s, "motivos": motivos, "ok": not motivos}


def acompanhar(ler_chegadas: Callable[[], Mapping[str, datetime | None]],
               ler_estado: Callable[[], dict[str, Any]], maximo_s: float,
               relogio: Callable[[], float] = time.monotonic,
               dormir: Callable[[float], None] = time.sleep,
               ) -> tuple[dict[str, datetime | None], list[dict[str, Any]]]:
    """Espera as três tabelas ou o prazo; devolve as chegadas e o estado amostrado no caminho."""
    inicio = relogio()
    chegadas: dict[str, datetime | None] = dict.fromkeys(JOBS)
    amostras = [ler_estado()]
    ultima = inicio
    while True:
        for job, quando in ler_chegadas().items():
            chegadas[job] = chegadas[job] or quando
        agora = relogio()
        completo = all(chegadas.values())
        if completo or agora - ultima >= PASSO_ESTADO_S:
            amostras.append(ler_estado())
            ultima = agora
        if completo or agora - inicio >= maximo_s:
            return chegadas, amostras
        dormir(PASSO_S)


# ------------------------------------------------------------------ leituras


MARCOS_OLTP = {
    "core.contrato": "SELECT max(atualizado_em) FROM core.contrato",
    "core.cliente": "SELECT max(atualizado_em) FROM core.cliente",
    "core.calendario_operacional": "SELECT max(fechado_em) FROM core.calendario_operacional",
}
MARCOS_SERVING = {
    "serving.posicao_contrato": "SELECT max(atualizado_em) FROM serving.posicao_contrato",
    "serving.posicao_carteira": "SELECT max(atualizado_em) FROM serving.posicao_carteira",
    "serving.cliente_features": "SELECT max(atualizado_em) FROM serving.cliente_features",
    "serving.transicao_faixa": "SELECT max(gravado_em) FROM serving.transicao_faixa",
    "serving.alerta": "SELECT max(gravado_em) FROM serving.alerta",
}


def ler_marcos(oltp: Any, serving: Any) -> tuple[datetime, dict[str, datetime | None]]:
    marcos = {n: oltp.execute(c).fetchone()[0] for n, c in MARCOS_OLTP.items()}
    marcos |= {n: serving.execute(c).fetchone()[0] for n, c in MARCOS_SERVING.items()}
    return oltp.execute("SELECT clock_timestamp()").fetchone()[0], marcos


def inicio_dos_jobs(flink: operar.Flink) -> dict[str, datetime]:
    """Desde quando cada job está em RUNNING: um reinício abre conexões novas e invalida o teste."""
    rodando = operar.ativos(flink) if flink.disponivel() else {}
    faltam = [n for n in ("validador", *JOBS) if rodando.get(n, {}).get("state") != "RUNNING"]
    if faltam:
        raise operar.PreCondicao(f"jobs fora de RUNNING ({', '.join(faltam)}): "
                                 "rode `make streaming-up`")
    return {f"job {n}": datetime.fromtimestamp(
        flink.detalhe(rodando[n]["jid"])["timestamps"]["RUNNING"] / 1000, UTC) for n in JOBS}


def escolher_contrato(oltp: Any, serving: Any, carencia_dias: int,
                      pedido: int | None = None) -> dict[str, Any]:
    """Um contrato ativo em atraso em que quitar a parcela mais antiga muda a faixa."""
    (dia,) = oltp.execute("SELECT max(data_referencia) FROM core.calendario_operacional").fetchone()
    if dia is None:
        raise operar.PreCondicao("nenhum dia fechado: rode `make seed`")
    linhas = oltp.execute(
        "SELECT contrato_id, vencida, proxima FROM ("
        "  SELECT p.contrato_id, p.data_vencimento AS vencida,"
        "         lead(p.data_vencimento) OVER parcelas AS proxima,"
        "         row_number() OVER parcelas AS ordem"
        "  FROM core.parcela p JOIN core.contrato c ON c.contrato_id = p.contrato_id"
        "  WHERE p.status = 'vencida' AND c.status = 'ativo'"
        "    AND (%(pedido)s::BIGINT IS NULL OR p.contrato_id = %(pedido)s)"
        "  WINDOW parcelas AS (PARTITION BY p.contrato_id ORDER BY p.data_vencimento)) v "
        "WHERE ordem = 1 AND proxima IS NOT NULL AND vencida < %(ate)s ORDER BY contrato_id",
        {"pedido": pedido, "ate": dia - timedelta(days=carencia_dias)}).fetchall()
    for contrato_id, vencida, proxima in linhas:
        if not muda_de_faixa(dia, vencida, proxima, carencia_dias):
            continue
        atual = serving.execute(
            "SELECT modalidade, uf, faixa_atraso, saldo_devedor FROM serving.posicao_contrato "
            "WHERE contrato_id = %s AND status = 'ativo'", (contrato_id,)).fetchone()
        # A posição precisa estar em dia com o banco, senão a mudança não seria a do pagamento.
        if atual and atual[2] == faixa((dia - vencida).days):
            return {"contrato_id": contrato_id, "modalidade": atual[0], "uf": atual[1],
                    "faixa_antes": atual[2], "faixa_esperada": faixa((dia - proxima).days)}
    raise operar.PreCondicao(
        f"contrato {pedido} não serve: precisa estar ativo, com duas parcelas vencidas, a mais "
        f"antiga há mais de {carencia_dias} dias" if pedido
        else "nenhum contrato em atraso serve para o teste")


def ler_chegadas(serving: Any, contrato: Mapping[str, Any], commit_em: datetime
                 ) -> dict[str, datetime | None]:
    def primeiro(consulta: str, *valores: Any) -> datetime | None:
        linha = serving.execute(consulta, valores).fetchone()
        return linha[0] if linha else None

    return {
        "posicao": primeiro(
            "SELECT atualizado_em FROM serving.posicao_contrato WHERE contrato_id = %s "
            "AND atualizado_em > %s AND faixa_atraso = %s",
            contrato["contrato_id"], commit_em, contrato["faixa_esperada"]),
        "carteira": primeiro(
            "SELECT atualizado_em FROM serving.posicao_carteira WHERE modalidade = %s "
            "AND uf = %s AND atualizado_em > %s",
            contrato["modalidade"], contrato["uf"], commit_em),
        "espelho": primeiro(
            "SELECT min(gravado_em) FROM serving.transicao_faixa WHERE contrato_id = %s "
            "AND gravado_em > %s", contrato["contrato_id"], commit_em),
    }


def _docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True,
                          encoding="utf-8", errors="replace", timeout=60).stdout


def ler_watermarks(flink: operar.Flink) -> dict[str, dict[str, list[int | None]]]:
    """`job → operador → watermark por subtarefa`, em ms desde 1970 (None: ainda sem watermark)."""
    rodando = operar.ativos(flink)
    return {job: {v["name"][:80]: flink.watermarks(rodando[job]["jid"], v["id"])
                  for v in flink.detalhe(rodando[job]["jid"]).get("vertices", [])}
            for job in JOBS if job in rodando}


def ler_estado(flink: operar.Flink, conteiner: str) -> dict[str, Any]:
    """Uma falha de leitura entra na amostra e não interrompe a medição."""
    amostra: dict[str, Any] = {"em": datetime.now(UTC).isoformat(timespec="seconds")}
    try:
        amostra["conexoes"] = ler_sockets(
            _docker("exec", conteiner, "cat", "/proc/net/tcp", "/proc/net/tcp6"))
        amostra["watermarks"] = ler_watermarks(flink)
    except (operar.ErroFlink, OSError, subprocess.SubprocessError) as erro:
        amostra["erro"] = type(erro).__name__
    return amostra


class Vigia(threading.Thread):
    """Anota quando o evento do contrato aparece em cada tópico, a partir do fim atual deles."""

    def __init__(self, contrato_id: int, topicos: Iterable[str] = TOPICOS) -> None:
        super().__init__(daemon=True)
        self.contrato_id = contrato_id
        self.topicos = tuple(topicos)
        self.vistos: dict[str, str] = {}
        self.erro: str | None = None
        self.pronto = threading.Event()
        self.parar = threading.Event()

    def run(self) -> None:
        import os

        from confluent_kafka import DeserializingConsumer, TopicPartition
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroDeserializer

        consumidor = None
        try:
            cliente = SchemaRegistryClient(
                {"url": os.environ.get("CONTRATOS_REGISTRO", "http://127.0.0.1:18081")})
            consumidor = DeserializingConsumer({
                "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092"),
                "group.id": "pagamento-isolado", "enable.auto.commit": False,
                "isolation.level": "read_committed",
                "value.deserializer": AvroDeserializer(cliente)})
            posicoes = []
            for topico in self.topicos:
                for p in consumidor.list_topics(topico, timeout=15).topics[topico].partitions:
                    _, fim = consumidor.get_watermark_offsets(TopicPartition(topico, p), timeout=15)
                    posicoes.append(TopicPartition(topico, p, fim))
            consumidor.assign(posicoes)
            self.pronto.set()
            while not self.parar.is_set() and len(self.vistos) < len(self.topicos):
                msg = consumidor.poll(0.5)
                if msg is None or msg.error() or msg.value() is None:
                    continue
                if msg.value().get("contrato_id") == self.contrato_id:
                    self.vistos.setdefault(
                        msg.topic(), datetime.now(UTC).isoformat(timespec="milliseconds"))
        except Exception as erro:  # o relatório sai mesmo sem os horários dos tópicos
            self.erro = type(erro).__name__
        finally:
            self.pronto.set()
            if consumidor is not None:
                consumidor.close()


# ------------------------------------------------------------------ comando


def executar(contrato_pedido: int | None, maximo_s: float) -> dict[str, Any]:
    import psycopg

    from db.conexao import dsn_admin_serving, dsn_debezium, dsn_simulador
    from simulator import pagamento_marcado
    from simulator.configuracao import carregar

    flink = operar.Flink()
    carencia = carregar()["atraso"]["atraso_maximo_dias"]
    with psycopg.connect(dsn_debezium(), autocommit=True) as oltp, \
            psycopg.connect(dsn_admin_serving(), autocommit=True) as serving:
        agora, marcos = ler_marcos(oltp, serving)
        silencio = conferir_silencio(agora, {**marcos, **inicio_dos_jobs(flink)})
        contrato = escolher_contrato(oltp, serving, carencia, contrato_pedido)
        conteiner = conteiner_taskmanager()
        vigia = Vigia(contrato["contrato_id"])
        vigia.start()
        if not vigia.pronto.wait(120) or vigia.erro:
            raise operar.PreCondicao(f"não consegui ler os tópicos: {vigia.erro or 'sem resposta'}")
        try:
            pago = pagamento_marcado.executar(dsn_simulador(), contrato["contrato_id"],
                                              vencida=True)
        except pagamento_marcado.PreCondicao as erro:
            raise operar.PreCondicao(str(erro)) from None
        # O gatilho do banco grava este horário logo antes do commit: o mesmo relógio do serving.
        (commit_em,) = oltp.execute(
            "SELECT atualizado_em FROM core.contrato WHERE contrato_id = %s",
            (contrato["contrato_id"],)).fetchone()
        chegadas, amostras = acompanhar(
            lambda: ler_chegadas(serving, contrato, commit_em),
            lambda: ler_estado(flink, conteiner), maximo_s)
    vigia.parar.set()
    vigia.join(30)
    try:
        erros = erros_de_gravacao(_docker(
            "logs", "--since", commit_em.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"), conteiner))
    except (OSError, subprocess.SubprocessError) as erro:
        erros = [{"em": "", "mensagem": "log não lido", "causa": type(erro).__name__}]

    def texto(quando: datetime | None) -> str | None:
        return None if quando is None else quando.astimezone(UTC).isoformat(timespec="milliseconds")

    return {
        "contrato": contrato, "parcela": pago["parcela"], "sem_trafego_s": silencio,
        "commit_em": texto(commit_em), "topicos_em": vigia.vistos,
        "serving_em": {DESTINOS[j]: texto(q) for j, q in chegadas.items()},
        **avaliar(commit_em, chegadas),
        "erros_de_gravacao": erros, "amostras": amostras,
    }


def main(argv: list[str] | None = None) -> int:
    import psycopg

    from db.conexao import PreCondicao as SemEnv

    parser = argparse.ArgumentParser(prog="python -m flink.pagamento_isolado")
    parser.add_argument("--contrato", type=int)
    parser.add_argument("--limite-min", type=float, default=25,
                        help="quanto esperar antes de desistir; o critério continua em 60 s")
    parser.add_argument("--saida", type=Path, default=SAIDA)
    args = parser.parse_args(argv)
    try:
        if args.saida.exists():
            raise operar.PreCondicao(f"{args.saida} já existe; escolha outro nome em SAIDA")
        resultado = executar(args.contrato, args.limite_min * 60)
    except (operar.PreCondicao, SemEnv) as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except (operar.ErroFlink, psycopg.Error, OSError, subprocess.SubprocessError) as erro:
        log.erro("pagamento_isolado_falhou", operar.higienizar_causa(str(erro))[:500])
        return 1
    texto = json.dumps(resultado, indent=2, ensure_ascii=False)
    args.saida.parent.mkdir(parents=True, exist_ok=True)
    args.saida.write_text(texto + "\n", encoding="utf-8")
    print(texto)
    log.info("pagamento_isolado_medido", ok=resultado["ok"], demora_s=resultado["demora_s"])
    return 0 if resultado["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
