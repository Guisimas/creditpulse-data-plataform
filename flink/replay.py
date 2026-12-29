"""Replay: refaz o `serving` relendo os tópicos `valido.*` da sessão, a partir de um ponto.

Uso:
    python -m flink.replay ponto
    python -m flink.replay listar
    python -m flink.replay executar (--offset TOPICO:PARTICAO:OFFSET | --data ISO) [--confirmar]

- `ponto` guarda o estado dos cinco jobs que gravam o `serving` (savepoints, sem parar os jobs) e
  depois uma cópia das tabelas. A ordem importa: a cópia pode estar à frente do estado, porque o
  replay grava de novo por cima; atrás dele, perderia eventos.
- `executar` parte do ponto guardado mais recente que não passe do instante pedido, ou do início da
  sessão, que é sempre um ponto válido (tudo vazio). O offset é o de um evento de `valido.*`, e vale
  o horário dele. Sem `--confirmar`, só mostra o que faria.

O `validador` e o `arquivamento` ficam fora: relê-los duplicaria `valido.*` e o histórico do data
lake.
O envio dos alertas é guardado antes e reposto depois, com o `alert-relay` parado no meio, então
nenhum alerta já enviado é enviado de novo. `resumo_envio`, `parametro_provisao` e `pd_contrato`
nunca são tocadas.

Se parar no meio, o `serving` fica parcial e o envio, pausado. Não há como desfazer: rode de novo.

Os pontos ficam em `flink/.replay/` (fora do Git) e valem só para a sessão em que foram criados.

Saída: 0 feito (ou só mostrado), 1 falha, 2 pré-condição (nada foi alterado).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from flink import operar, sessao
from flink.comparar import TABELAS
from flink.log_json import Log

RAIZ = Path(__file__).resolve().parent
PASTA = RAIZ / ".replay"
INICIO = "inicio"
PREFIXO_VALIDO = "valido.core."
# Os jobs que gravam o serving e o que cada um lê.
TOPICOS: dict[str, tuple[str, ...]] = {
    "posicao": tuple(PREFIXO_VALIDO + t for t in
                     ("contrato", "cliente", "parcela", "calendario_operacional")),
    "carteira": ("interno.posicao_contrato", "valido.core.cliente", "valido.core.proposta"),
    "velocity": ("valido.core.proposta", "valido.core.cliente"),
    "concentracao": ("valido.core.cliente", "valido.core.contrato"),
    "espelho": ("credito.contrato.faixa_atraso.v1", "credito.alerta.v1"),
}
JOBS = tuple(TOPICOS)
ENVIO = ("status_envio", "enviado_em", "mensagem_id", "resumo_id", "reservado_em", "tentativas",
         "motivo")
ESTADOS = ("validado", "confirmado", "parado", "restaurado", "reprocessando", "concluido")
# Tudo lido e nada novo por este tempo: cobre a ociosidade das fontes (10 s), que ainda solta os
# últimos eventos, e mais um checkpoint, que é quando os alertas aparecem no tópico deles.
QUIETO_S = 75

log = Log("flink")


class PreCondicao(RuntimeError):
    pass


class Desistiu(PreCondicao):
    """Nada tinha sido alterado ainda."""


class Falha(RuntimeError):
    pass


# ------------------------------------------------------------------ pontos


@dataclass(frozen=True)
class Ponto:
    """Um estado guardado. `criado_em` e `concluido_em`: começo e fim dos savepoints."""

    ponto_id: str
    sessao: str
    criado_em: datetime
    concluido_em: datetime
    savepoints: Mapping[str, str]
    offsets: Mapping[str, Mapping[str, int]]
    copia: Mapping[str, Any]

    def em_json(self) -> dict[str, Any]:
        return {**self.__dict__, "criado_em": self.criado_em.isoformat(),
                "concluido_em": self.concluido_em.isoformat()}


def ler_pontos(pasta: Path) -> list[Ponto]:
    """Do mais antigo ao mais novo. Uma pasta sem `ponto.json` é de um ponto que não terminou."""
    pontos = []
    for arquivo in sorted(pasta.glob("*/ponto.json")):
        d = json.loads(arquivo.read_text(encoding="utf-8"))
        pontos.append(Ponto(**{**d, "criado_em": datetime.fromisoformat(d["criado_em"]),
                               "concluido_em": datetime.fromisoformat(d["concluido_em"])}))
    return pontos


def escolher(pontos: Iterable[Ponto], sessao_atual: str, instante: datetime) -> Ponto | None:
    """O mais recente desta sessão cujo estado não passe do instante; None é o início da sessão."""
    servem = [p for p in pontos if p.sessao == sessao_atual and p.concluido_em <= instante]
    return max(servem, key=lambda p: p.concluido_em, default=None)


def ler_offset(texto: str) -> tuple[str, int, int]:
    try:
        topico, particao, offset = texto.rsplit(":", 2)
        lido = topico, int(particao), int(offset)
    except ValueError:
        raise PreCondicao(f"offset inválido: {texto!r}; use TOPICO:PARTICAO:OFFSET") from None
    if not topico.startswith(PREFIXO_VALIDO) or lido[1] < 0 or lido[2] < 0:
        raise PreCondicao(f"o offset precisa ser de um tópico {PREFIXO_VALIDO}*: {texto!r}")
    return lido


def ler_data(texto: str) -> datetime:
    try:
        data = datetime.fromisoformat(texto)
    except ValueError:
        raise PreCondicao(f"data inválida: {texto!r}; use 2026-12-28T10:30:00-03:00") from None
    if data.tzinfo is None:
        raise PreCondicao("a data precisa do fuso horário, por exemplo 2026-12-28T10:30:00-03:00")
    return data.astimezone(UTC)


# ------------------------------------------------------------------ acesso ao ambiente


class Ambiente:
    """O que o replay lê e muda fora dele (substituído nos testes)."""

    def __init__(self, dsn_serving: str, dsn_oltp: str, flink: operar.Flink | None = None) -> None:
        self.dsn = dsn_serving
        self.dsn_oltp = dsn_oltp
        self.flink = flink or operar.Flink()

    def agora(self) -> datetime:
        return datetime.now(UTC)

    def sessao(self) -> str:
        return sessao.id_atual()

    def conferir_simulador_parado(self) -> None:
        from connect.reconciliar import SimuladorLigado, conferir_simulador_parado

        try:
            conferir_simulador_parado(self.dsn_oltp, 30)
        except SimuladorLigado as erro:
            raise PreCondicao(str(erro)) from None

    # ---------------------------------------------------------------- Kafka

    def _consumidor(self, **extra: Any) -> Any:
        import os

        from confluent_kafka import Consumer

        return Consumer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092"),
                         "group.id": "flink-replay", "enable.auto.commit": False, **extra})

    def limites(self, topicos: Iterable[str]) -> dict[str, dict[int, tuple[int, int]]]:
        """Tópico → partição → (primeiro offset disponível, próximo offset)."""
        from confluent_kafka import TopicPartition

        c = self._consumidor()
        try:
            existentes = c.list_topics(timeout=15).topics
            faltando = sorted(set(topicos) - set(existentes))
            if faltando:
                raise PreCondicao(f"tópicos ausentes: {', '.join(faltando)}")
            return {t: {p: c.get_watermark_offsets(TopicPartition(t, p), timeout=15)
                        for p in existentes[t].partitions} for t in topicos}
        finally:
            c.close()

    def horario(self, topico: str, particao: int, offset: int) -> datetime:
        """Quando a mensagem foi gravada no tópico."""
        from confluent_kafka import TopicPartition

        c = self._consumidor(**{"enable.partition.eof": True})
        try:
            c.assign([TopicPartition(topico, particao, offset)])
            msg = c.poll(20)
            if msg is None or msg.error():
                raise PreCondicao(f"não consegui ler {topico}:{particao}:{offset}")
            return datetime.fromtimestamp(msg.timestamp()[1] / 1000, UTC)
        finally:
            c.close()

    def esquecer_grupos(self, jobs: Iterable[str]) -> None:
        """Apaga os offsets confirmados: sem savepoint, o job volta ao começo dos tópicos.

        Com savepoint também: os offsets antigos estão à frente e fariam o atraso parecer zero.
        """
        from confluent_kafka import KafkaError, KafkaException

        from connect.topicos import admin_padrao

        # O cliente precisa de uma variável: solto na expressão, ele some antes da resposta.
        admin = admin_padrao()
        pendentes = [f"flink-{j}" for j in jobs]
        limite = time.monotonic() + 120
        while pendentes:
            ocupados = []
            for grupo, futuro in admin.delete_consumer_groups(pendentes).items():
                try:
                    futuro.result(timeout=30)
                except KafkaException as erro:
                    codigo = erro.args[0].code()
                    if codigo == KafkaError.NON_EMPTY_GROUP:  # o job ainda está saindo do grupo
                        ocupados.append(grupo)
                    elif codigo != KafkaError.GROUP_ID_NOT_FOUND:
                        raise
            pendentes = ocupados
            if pendentes:
                if time.monotonic() > limite:
                    raise Falha(f"grupos ainda em uso depois de 120 s: {', '.join(pendentes)}")
                time.sleep(2)

    def atraso(self) -> dict[str, int]:
        """Por job, o que falta ler, contando a partição sem offset confirmado como não lida."""
        from confluent_kafka import ConsumerGroupTopicPartitions

        from connect.topicos import admin_padrao

        admin = admin_padrao()
        limites = self.limites({t for topicos in TOPICOS.values() for t in topicos})
        leitor = self._consumidor(**{"isolation.level": "read_committed",
                                     "enable.partition.eof": True})
        saida = {}
        try:
            for job, topicos in TOPICOS.items():
                grupo = f"flink-{job}"
                futuro = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(grupo)])
                lidos = {(tp.topic, tp.partition): tp.offset
                         for tp in futuro[grupo].result(timeout=15).topic_partitions}
                saida[job] = 0
                for topico in topicos:
                    for particao, (inicio, fim) in limites[topico].items():
                        posicao = max(lidos.get((topico, particao), -1), inicio)
                        saida[job] += operar.atraso_da_particao(
                            posicao, fim, lambda t=topico, p=particao, o=posicao:
                            operar._ha_registro(leitor, t, p, o))
        finally:
            leitor.close()
        return saida

    # ---------------------------------------------------------------- jobs e contêineres

    def rodando(self) -> dict[str, str]:
        return {n: j["jid"] for n, j in operar.ativos(self.flink).items()
                if n in JOBS and j["state"] == "RUNNING"}

    def savepoints(self) -> dict[str, str]:
        jobs = self.rodando()
        gatilhos = {n: self.flink.pedir_savepoint(jobs[n]) for n in JOBS}
        return {n: self.flink.esperar_savepoint(jobs[n], g) for n, g in gatilhos.items()}

    def parar_jobs(self) -> None:
        for nome, job in operar.ativos(self.flink).items():
            if nome in JOBS:
                self.flink.cancelar(job["jid"])
        limite = time.monotonic() + 180
        # Só depois de encerrados é que nenhum deles grava mais no serving.
        while any(j["name"] in JOBS and j["state"] not in ("CANCELED", "FAILED", "FINISHED")
                  for j in self.flink.jobs()):
            if time.monotonic() > limite:
                raise Falha("os jobs não pararam em 180 s")
            time.sleep(1)

    def subir_jobs(self, savepoints: Mapping[str, str]) -> None:
        with tempfile.TemporaryDirectory() as pasta:
            codigo = operar.submeter(self.flink, list(JOBS),
                                     lambda: operar.copiar_jar_da_imagem(Path(pasta)),
                                     dict(savepoints))
        if codigo:
            raise Falha("um dos jobs não subiu (veja o log job_falhou)")

    def _compose(self, *args: str) -> str:
        return subprocess.run(["docker", "compose", "--profile", "consumo", *args], check=True,
                              capture_output=True, text=True, timeout=120).stdout

    def relay_no_ar(self) -> bool:
        return bool(self._compose("ps", "-q", "--status", "running", "alert-relay").strip())

    def parar_relay(self) -> None:
        self._compose("stop", "alert-relay")

    def ligar_relay(self) -> None:
        self._compose("start", "alert-relay")

    # ---------------------------------------------------------------- serving

    def _conectar(self) -> Any:
        import psycopg

        return psycopg.connect(self.dsn)

    def envios_abertos(self) -> int:
        with self._conectar() as conn:
            return conn.execute(
                "SELECT (SELECT count(*) FROM serving.alerta "
                "        WHERE status_envio IN ('pendente', 'enviando')) + "
                "       (SELECT count(*) FROM serving.resumo_envio "
                "        WHERE status_envio IN ('pendente', 'enviando'))").fetchone()[0]

    def copiar_tabelas(self, pasta: Path) -> dict[str, Any]:
        from psycopg import sql

        copia = {}
        with self._conectar() as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            for tabela in TABELAS:
                arquivo = pasta / f"{tabela}.copy"
                nome = sql.Identifier("serving", tabela)
                with conn.cursor() as cur, arquivo.open("wb") as destino:
                    with cur.copy(sql.SQL("COPY {} TO STDOUT").format(nome)) as dados:
                        for bloco in dados:
                            destino.write(bloco)
                    copia[tabela] = {"arquivo": arquivo.name, "linhas": cur.rowcount}
        return copia

    def restaurar(self, pasta: Path | None, copia: Mapping[str, Any],
                  envio: list[dict[str, Any]]) -> None:
        """Numa transação só: esvazia as tabelas, traz a cópia (se houver) e repõe o envio."""
        from psycopg import sql

        with self._conectar() as conn:
            for tabela in TABELAS:
                nome = sql.Identifier("serving", tabela)
                # DELETE, e não TRUNCATE: quem consulta a API continua lendo a versão anterior.
                conn.execute(sql.SQL("DELETE FROM {}").format(nome))
                if pasta is None:
                    continue
                with conn.cursor() as cur:
                    with cur.copy(sql.SQL("COPY {} FROM STDIN").format(nome)) as dados:
                        with (pasta / copia[tabela]["arquivo"]).open("rb") as origem:
                            while bloco := origem.read(1 << 16):
                                dados.write(bloco)
                    if cur.rowcount != copia[tabela]["linhas"]:
                        raise Falha(f"{tabela}: a cópia tem {copia[tabela]['linhas']} linhas e "
                                    f"voltaram {cur.rowcount}")
            self._repor(conn, envio)

    def ler_envio(self) -> list[dict[str, Any]]:
        from psycopg.rows import dict_row

        with self._conectar() as conn:
            colunas = ", ".join(f"{c}::TEXT" for c in ("alerta_id", *ENVIO))
            return list(conn.cursor(row_factory=dict_row).execute(
                f"SELECT {colunas} FROM serving.alerta ORDER BY alerta_id"))

    def repor_envio(self, envio: list[dict[str, Any]]) -> int:
        with self._conectar() as conn:
            return self._repor(conn, envio)

    @staticmethod
    def _repor(conn: Any, envio: list[dict[str, Any]]) -> int:
        """Devolve as colunas de envio aos alertas que já existiam; os outros ficam `pendente`."""
        conn.execute("CREATE TEMP TABLE envio_antes ON COMMIT DROP AS "
                     f"SELECT alerta_id, {', '.join(ENVIO)} FROM serving.alerta WITH NO DATA")
        with conn.cursor() as cur:
            with cur.copy(f"COPY envio_antes (alerta_id, {', '.join(ENVIO)}) FROM STDIN") as dados:
                for linha in envio:
                    dados.write_row([linha[c] for c in ("alerta_id", *ENVIO)])
            atribuicoes = ", ".join(f"{c} = e.{c}" for c in ENVIO)
            cur.execute(f"UPDATE serving.alerta a SET {atribuicoes} FROM envio_antes e "
                        "WHERE a.alerta_id = e.alerta_id")
            return cur.rowcount


# ------------------------------------------------------------------ guardar um ponto


def guardar_ponto(amb: Ambiente, pasta: Path = PASTA) -> Ponto:
    em_andamento(pasta)
    faltando = [j for j in JOBS if j not in amb.rodando()]
    if faltando:
        raise PreCondicao(f"jobs fora do ar: {', '.join(faltando)}")
    sessao_atual = amb.sessao()
    criado_em = amb.agora()
    ponto_id = criado_em.strftime("%Y%m%dT%H%M%SZ")
    destino = pasta / ponto_id
    destino.mkdir(parents=True)
    savepoints = amb.savepoints()
    concluido_em = amb.agora()
    offsets = {t: {str(p): fim for p, (_, fim) in particoes.items()}
               for t, particoes in amb.limites(topicos_validos()).items()}
    ponto = Ponto(ponto_id, sessao_atual, criado_em, concluido_em, savepoints, offsets,
                  amb.copiar_tabelas(destino))
    _gravar(destino / "ponto.json", ponto.em_json())
    log.info("ponto_guardado", ponto_id=ponto_id,
             linhas={t: c["linhas"] for t, c in ponto.copia.items()})
    return ponto


def topicos_validos() -> list[str]:
    return sorted({t for topicos in TOPICOS.values() for t in topicos
                   if t.startswith(PREFIXO_VALIDO)})


def _gravar(caminho: Path, dados: Any) -> None:
    """De uma vez: um arquivo pela metade nunca fica com o nome final."""
    caminho.parent.mkdir(parents=True, exist_ok=True)
    provisorio = caminho.with_suffix(".tmp")
    provisorio.write_text(json.dumps(dados, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    provisorio.replace(caminho)


def _ler(caminho: Path) -> Any:
    try:
        return json.loads(caminho.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None


def em_andamento(pasta: Path) -> None:
    """Recusa guardar um ponto com o `serving` pela metade."""
    anterior = _ler(pasta / "replay.json")
    if anterior and _parcial(anterior):
        raise PreCondicao("um replay parou no meio e o serving está parcial: termine-o antes, "
                          "com `make replay`")


def _parcial(replay: Mapping[str, Any]) -> bool:
    """Se o replay registrado já tinha mexido em algo e não terminou."""
    ultimo = replay["passo"]
    return replay["estado"] != "concluido" and ESTADOS.index(ultimo) >= ESTADOS.index("confirmado")


# ------------------------------------------------------------------ executar


@dataclass(frozen=True)
class Plano:
    pedido: str
    instante: datetime
    sessao: str
    ponto: Ponto | None
    mensagens: int
    retomada: bool

    def em_json(self) -> dict[str, Any]:
        return {
            "pedido": self.pedido, "instante_pedido": self.instante.isoformat(),
            "parte_de": self.ponto.ponto_id if self.ponto else INICIO,
            "estado_de": self.ponto.concluido_em.isoformat() if self.ponto else None,
            "mensagens_a_reler": self.mensagens, "jobs": list(JOBS), "tabelas": list(TABELAS),
            "retomada_de_replay_interrompido": self.retomada,
        }


def planejar(amb: Ambiente, pasta: Path, offset: str | None, data: str | None) -> Plano:
    """Valida tudo antes de qualquer mudança."""
    if (offset is None) == (data is None):
        raise PreCondicao("informe o ponto de partida: ou o offset ou a data")
    sessao_atual = amb.sessao()
    limites = amb.limites(sorted({t for topicos in TOPICOS.values() for t in topicos}))
    if offset is not None:
        topico, particao, numero = ler_offset(offset)
        if topico not in limites or particao not in limites[topico]:
            raise PreCondicao(f"{topico}:{particao} não é lido por nenhum dos jobs do replay")
        inicio, fim = limites[topico][particao]
        if not inicio <= numero < fim:
            raise PreCondicao(f"offset fora do que está disponível: {topico}:{particao} vai de "
                              f"{inicio} a {fim - 1}")
        instante = amb.horario(topico, particao, numero)
    else:
        instante = ler_data(data or "")
        if instante > amb.agora():
            raise PreCondicao("a data está no futuro")
        primeiros = [amb.horario(t, p, i) for t, particoes in limites.items()
                     if t.startswith(PREFIXO_VALIDO) for p, (i, f) in particoes.items() if i < f]
        if not primeiros or instante < min(primeiros):
            raise PreCondicao("a data é anterior ao primeiro evento disponível nesta sessão")
    ponto = escolher(ler_pontos(pasta), sessao_atual, instante)
    if ponto is None and any(i > 0 for t, p in limites.items() for i, _ in p.values()):
        raise PreCondicao("o começo da sessão já expirou nos tópicos e não há ponto guardado antes "
                          "do instante pedido")
    lidos = ponto.offsets if ponto else {}
    mensagens = sum(f - lidos.get(t, {}).get(str(p), i) for t in topicos_validos()
                    for p, (i, f) in limites[t].items())
    anterior = _ler(pasta / "replay.json")
    retomada = bool(anterior and anterior["sessao"] == sessao_atual and _parcial(anterior))
    if not retomada:
        faltando = [j for j in JOBS if j not in amb.rodando()]
        if faltando:
            raise PreCondicao(f"jobs fora do ar: {', '.join(faltando)}")
        conferir_envios(amb)
    amb.conferir_simulador_parado()
    return Plano(offset or data or "", instante, sessao_atual, ponto, mensagens, retomada)


def conferir_envios(amb: Ambiente) -> None:
    abertos = amb.envios_abertos()
    if abertos:
        raise PreCondicao(f"{abertos} envio(s) de alerta ainda em aberto: espere terminarem")


def esperar_refeito(amb: Ambiente, maximo_s: float, quieto_s: float = QUIETO_S, passo_s: float = 5,
                    relogio: Callable[[], float] = time.monotonic,
                    dormir: Callable[[float], None] = time.sleep) -> None:
    """Espera tudo lido e nada de novo nas saídas por `quieto_s` seguidos."""
    inicio = relogio()
    desde: float | None = None
    marca: Any = None
    while True:
        faltando = [j for j in JOBS if j not in amb.rodando()]
        atraso = amb.atraso()
        fins = {t: {p: f for p, (_, f) in particoes.items()} for t, particoes in amb.limites(
            {t for topicos in TOPICOS.values() for t in topicos}).items()}
        agora = relogio()
        if faltando or any(atraso.values()) or fins != marca:
            desde, marca = None, fins
        if not faltando and not any(atraso.values()):
            desde = agora if desde is None else desde
            if agora - desde >= quieto_s:
                return
        if agora - inicio >= maximo_s:
            raise Falha(f"o reprocessamento não terminou em {maximo_s:.0f} s: atraso {atraso}, "
                        f"fora do ar {faltando}")
        dormir(passo_s)


def executar(amb: Ambiente, plano: Plano, pasta: Path = PASTA, maximo_s: float = 3600,
             esperar: Callable[[Ambiente, float], None] = esperar_refeito) -> dict[str, Any]:
    """Faz o replay. Cada passo fica gravado antes do seguinte; uma falha deixa o relay parado."""
    arquivo, arquivo_envio = pasta / "replay.json", pasta / "envio.json"
    anterior = _ler(arquivo) if plano.retomada else None
    # Na retomada, o que vale é como estava antes da primeira tentativa.
    relay = anterior["relay_no_ar"] if anterior else amb.relay_no_ar()
    registro: dict[str, Any] = {**plano.em_json(), "sessao": plano.sessao, "relay_no_ar": relay,
                                "inicio": amb.agora().isoformat()}

    def passo(nome: str, **extra: Any) -> None:
        registro.update(estado=nome, passo=nome, **extra)
        _gravar(arquivo, registro)
        log.info("replay_passo", estado=nome)

    if not anterior:
        arquivo_envio.unlink(missing_ok=True)
        passo("validado")
    try:
        passo("confirmado")
        sessao.gravar_estado("replay", {"em_andamento": True, "inicio": registro["inicio"]})
        amb.parar_relay()
        if not anterior and amb.envios_abertos():  # chegou um entre a validação e a parada
            if relay:
                amb.ligar_relay()
            passo("concluido", desistiu=True)
            sessao.gravar_estado("replay", {"em_andamento": False})
            raise Desistiu("um alerta novo começou a ser enviado: nada foi alterado, tente de novo")
        amb.parar_jobs()
        envio = _ler(arquivo_envio)
        if envio is None:
            envio = amb.ler_envio()
            _gravar(arquivo_envio, envio)
        passo("parado")
        origem = pasta / plano.ponto.ponto_id if plano.ponto else None
        amb.restaurar(origem, plano.ponto.copia if plano.ponto else {}, envio)
        amb.esquecer_grupos(JOBS)
        passo("restaurado")
        amb.subir_jobs(plano.ponto.savepoints if plano.ponto else {})
        passo("reprocessando")
        esperar(amb, maximo_s)
        repostos = amb.repor_envio(envio)
        if relay:
            amb.ligar_relay()
        passo("concluido", fim=amb.agora().isoformat(), alertas_com_envio_reposto=repostos)
        sessao.gravar_estado("replay", {"em_andamento": False})
        arquivo_envio.unlink()
    except Desistiu:
        raise
    except BaseException as erro:
        registro.update(estado="falhou", erro=f"{type(erro).__name__}: {erro}"[:500])
        _gravar(arquivo, registro)
        log.erro("replay_interrompido",
                 "o serving está parcial e o envio de alertas, pausado; não há como desfazer: rode "
                 "o mesmo comando de novo", passo=registro["passo"])
        raise
    return registro


# ------------------------------------------------------------------ comando


def listar(amb: Ambiente, pasta: Path = PASTA) -> dict[str, Any]:
    atual = amb.sessao()
    return {
        "sessao": atual,
        "pontos": [{"ponto_id": INICIO, "concluido_em": None}] + [
            {"ponto_id": p.ponto_id, "concluido_em": p.concluido_em.isoformat(),
             "offsets": p.offsets} for p in ler_pontos(pasta) if p.sessao == atual],
        "disponivel": {t: {str(p): {"primeiro": i, "ultimo": f - 1}
                           for p, (i, f) in particoes.items() if f > i}
                       for t, particoes in amb.limites(topicos_validos()).items()},
    }


def main(argv: list[str] | None = None) -> int:
    from db.conexao import PreCondicao as PreCondicaoDb
    from db.conexao import dsn_admin_serving, dsn_debezium

    parser = argparse.ArgumentParser(prog="python -m flink.replay")
    sub = parser.add_subparsers(dest="comando", required=True)
    sub.add_parser("ponto")
    sub.add_parser("listar")
    p_exec = sub.add_parser("executar")
    p_exec.add_argument("--offset")
    p_exec.add_argument("--data")
    p_exec.add_argument("--confirmar", action="store_true")
    p_exec.add_argument("--maximo-min", type=float, default=60)
    args = parser.parse_args(argv)
    try:
        amb = Ambiente(dsn_admin_serving(), dsn_debezium())
        if args.comando == "ponto":
            saida: Any = guardar_ponto(amb).em_json()
        elif args.comando == "listar":
            saida = listar(amb)
        else:
            plano = planejar(amb, PASTA, args.offset, args.data)
            print(json.dumps(plano.em_json(), ensure_ascii=False, indent=2))
            log.aviso("replay_dado_parcial", "durante o replay, a API e o relatório mostram dado "
                      "parcial, e o envio de alertas fica pausado")
            if not args.confirmar:
                log.info("replay_nao_confirmado", dica="nada mudou; para fazer, use CONFIRMAR=1")
                return 0
            try:
                saida = executar(amb, plano, PASTA, args.maximo_min * 60)
            except Desistiu:
                raise
            except PreCondicao as erro:  # já tinha começado: é falha, não recusa
                raise Falha(str(erro)) from None
        print(json.dumps(saida, ensure_ascii=False, indent=2))
        return 0
    except (PreCondicao, PreCondicaoDb) as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except KeyboardInterrupt:
        return 1
    except Exception as erro:  # noqa: BLE001
        log.erro("replay_falhou", operar.higienizar_causa(f"{type(erro).__name__}: {erro}")[:800])
        return 1


if __name__ == "__main__":
    sys.exit(main())
