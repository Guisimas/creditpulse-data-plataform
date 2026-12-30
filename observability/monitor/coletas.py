"""As fontes do `monitor-saude`: uma função ou classe por origem, cada uma devolve as amostras.

Papéis do banco: `api_reader` no `serving` (já lê todas as tabelas, e os alertas pela visão) e
`simulador` no `oltp`, o mesmo que grava a sonda da captura. Os horários da latência ponta a ponta
vêm do relógio do Postgres; os da sonda, do relógio deste processo.
"""

from __future__ import annotations

import re
import time
import uuid
from collections import deque
from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

from connect.latencia import Leitor, Medicao, percentil
from flink import operar, sessao
from flink.latencia import Amostrador, JanelaMovel
from observability.monitor.metricas import Amostra, Fonte, log

JANELA_S = 300
QUANTIS = (("0.5", 50), ("0.95", 95), ("0.99", 99))
# O Brasil não tem horário de verão desde 2019, e a imagem não precisa da base de fusos.
BRASILIA = timezone(timedelta(hours=-3))
HORA_DA_CARGA = 8
SITUACOES_DE_ENVIO = ("pendente", "enviando", "enviado", "falhou")
TABELAS = {"posicao_contrato": "atualizado_em", "posicao_carteira": "atualizado_em",
           "cliente_features": "atualizado_em", "transicao_faixa": "gravado_em",
           "alerta": "gravado_em"}
# O papel de leitura não vê a tabela dos alertas, que traz o identificador completo: lê a visão.
VISOES = {"alerta": "alerta_consumo"}


def _quantis(metrica: str, valores: list[float], por_segundo: float) -> list[Amostra]:
    return [Amostra(metrica, percentil(valores, p) / por_segundo, (rotulo,))
            for rotulo, p in QUANTIS if valores]


def conectar(dsn: str) -> Any:
    import psycopg

    # Uma conexão morta em silêncio dá erro em 30 s, em vez de prender o laço por 16 min.
    return psycopg.connect(dsn, autocommit=True, keepalives_idle=60, keepalives_interval=10,
                           keepalives_count=3, tcp_user_timeout=30_000)


# ------------------------------------------------------------------ latências


class LatenciaPontaAPonta:
    """A medição de `flink.latencia`, sem fim, sobre os últimos 5 minutos."""

    def __init__(self, dsn_oltp: str, dsn_serving: str,
                 conexao: Callable[[str], Any] = conectar) -> None:
        self._dsns = (dsn_oltp, dsn_serving)
        self._conectar = conexao
        self._conexoes: list[Any] = []
        self._amostrador: Amostrador | None = None
        self._janela = JanelaMovel(JANELA_S)

    def _fechar(self) -> None:
        for conn in self._conexoes:
            try:
                conn.close()
            except Exception:  # noqa: BLE001, S110
                pass
        self._conexoes, self._amostrador = [], None

    def __call__(self) -> list[Amostra]:
        try:
            if not self._conexoes:
                for dsn in self._dsns:
                    self._conexoes.append(self._conectar(dsn))
            oltp, serving = self._conexoes
            agora = datetime.now(UTC)
            if self._amostrador is None:
                self._amostrador = Amostrador(oltp, agora)
            # Só os fechamentos recentes interessam; o resto já saiu da janela.
            self._amostrador.inicio = max(self._amostrador.inicio,
                                          agora - timedelta(seconds=2 * JANELA_S))
            self._amostrador.passo(oltp, serving)
            self._janela.recolher(self._amostrador.medicao, agora)
        except Exception:
            self._fechar()  # recomeça com conexões novas na próxima volta
            raise
        valores = self._janela.valores()
        return [Amostra("creditpulse_e2e_amostras", len(valores)),
                *_quantis("creditpulse_e2e_latencia_segundos", valores, 1000)]


class LatenciaDaCaptura:
    """A sonda de `connect.latencia`, sem fim: uma linha por volta e o leitor numa thread."""

    def __init__(self, dsn: str, bootstrap: str, registro: str,
                 conexao: Callable[[str], Any] = conectar,
                 leitor: Callable[..., Any] = Leitor) -> None:
        self._dsn, self._bootstrap, self._registro = dsn, bootstrap, registro
        self._conectar, self._criar_leitor = conexao, leitor
        self._conn: Any = None
        self._leitor: Any = None
        self.medicao = Medicao(execucao_id=str(uuid.uuid4()), intervalo_s=0)
        self._numero = 0

    def _garantir_leitor(self) -> None:
        if self._leitor is not None and self._leitor.is_alive() and not self._leitor.erro:
            return
        self._leitor = self._criar_leitor(self.medicao, self._bootstrap, self._registro)
        self._leitor.start()
        if not self._leitor.pronto.wait(60) or self._leitor.erro:
            erro, self._leitor = self._leitor.erro, None
            raise RuntimeError("leitor da sonda não iniciou") from erro

    def _gravar(self) -> None:
        marca = str(uuid.uuid5(uuid.UUID(self.medicao.execucao_id), str(self._numero)))
        self._numero += 1
        try:
            if self._conn is None:
                self._conn = self._conectar(self._dsn)
            antes = time.monotonic()
            self._conn.execute(
                "INSERT INTO monitoramento.sonda_latencia (execucao_id) VALUES (%s)", (marca,))
        except Exception:
            conn, self._conn = self._conn, None
            if conn is not None:
                conn.close()
            raise
        with self.medicao.trava:
            self.medicao.enviadas[marca] = antes

    def __call__(self) -> list[Amostra]:
        self._garantir_leitor()
        self._gravar()
        limite = time.monotonic() - JANELA_S
        with self.medicao.trava:
            for marcas in (self.medicao.enviadas, self.medicao.recebidas):
                for marca in [m for m, quando in marcas.items() if quando < limite]:
                    del marcas[marca]
            valores = [self.medicao.recebidas[m] - t0
                       for m, t0 in self.medicao.enviadas.items() if m in self.medicao.recebidas]
        return _quantis("creditpulse_cdc_latencia_segundos", valores, 1)


# ------------------------------------------------------------------ banco


def carga_atrasada(agora: datetime, inicio: date | None, ultima: datetime | None) -> bool:
    """Se já passou das 8h de Brasília, a cobrança começou e não há carga de hoje."""
    if inicio is None:
        return False
    local = agora.astimezone(BRASILIA)
    if local.date() < inicio or local.hour < HORA_DA_CARGA:
        return False
    return ultima is None or ultima.astimezone(BRASILIA).date() < local.date()


def ler_serving(conn: Any, agora: datetime, inicio_da_carga: date | None) -> list[Amostra]:
    saida = []
    for tabela, coluna in TABELAS.items():
        (quando,) = conn.execute(
            f"SELECT max({coluna}) FROM serving.{VISOES.get(tabela, tabela)}").fetchone()
        if quando is not None:
            saida.append(Amostra("creditpulse_serving_atualizado_em", quando.timestamp(),
                                 (tabela,)))
    contagem = dict(conn.execute(
        "SELECT status_envio, count(*) FROM serving.alerta_consumo "
        "GROUP BY status_envio").fetchall())
    saida += [Amostra("creditpulse_envios_alertas", contagem.get(s, 0), (s,))
              for s in SITUACOES_DE_ENVIO]
    # A carga do dia conta pela execução concluída, mesmo sem dia novo (nenhuma linha mudou).
    (carga,) = conn.execute(
        "SELECT max(concluida_em) FROM serving.carga_diaria WHERE status = 'concluida'"
    ).fetchone()
    if carga is not None:
        saida.append(Amostra("creditpulse_carga_diaria_concluida_em", carga.timestamp(),
                             ("carga_diaria",)))
    ultima = conn.execute(
        "SELECT status FROM serving.carga_diaria ORDER BY iniciada_em DESC LIMIT 1").fetchone()
    if ultima is not None:
        saida.append(Amostra("creditpulse_carga_diaria_ultima_estado", 1, (ultima[0],)))
    dias = conn.execute(
        "SELECT coalesce(dia_simulado_fim - dia_simulado_inicio + 1, 0) FROM serving.carga_diaria "
        "WHERE status = 'concluida' ORDER BY concluida_em DESC LIMIT 1").fetchone()
    if dias is not None:
        saida.append(Amostra("creditpulse_carga_diaria_dias_processados", dias[0]))
    saida.append(Amostra("creditpulse_carga_diaria_atrasada",
                         int(carga_atrasada(agora, inicio_da_carga, carga))))
    return saida


def ler_fonte(conn: Any) -> list[Amostra]:
    (quando,) = conn.execute(
        "SELECT greatest((SELECT max(atualizado_em) FROM core.contrato),"
        " (SELECT max(atualizado_em) FROM core.cliente),"
        " (SELECT max(fechado_em) FROM core.calendario_operacional))").fetchone()
    return [] if quando is None else [
        Amostra("creditpulse_fonte_ultima_gravacao_em", quando.timestamp())]


# ------------------------------------------------------------------ componentes

ESPERA_REINICIO_S = (10.0, 120.0)  # a primeira e a maior entre dois reinícios
SCHEMA_INCOMPATIVEL = re.compile(r"(?i)incompatible|error code: (409|42\d)")


class Conector:
    """Estado do conector. Uma tarefa em falha é religada, porque o Kafka Connect não faz isso.

    Uma queda do banco de pouco mais de um minuto já basta para o Debezium desistir. A espera entre
    as tentativas dobra até o teto. Schema incompatível fica como está: religar não resolve, e a
    correção é de uma pessoa.
    """

    def __init__(self, api: Any, relogio: Callable[[], float] = time.monotonic) -> None:
        self.api = api
        self.relogio = relogio
        self.reinicios = 0
        self._espera = ESPERA_REINICIO_S[0]
        self._ultimo: float | None = None

    def _cuidar(self, estado: Mapping[str, Any] | None) -> None:
        agora = self.relogio()
        if not estado or "FAILED" not in (estado["conector"], *estado["tarefas"]):
            # Só uma volta que dura zera a espera: a tarefa passa por RUNNING antes de cair de novo.
            if self._ultimo is not None and agora - self._ultimo > 2 * ESPERA_REINICIO_S[1]:
                self._ultimo, self._espera = None, ESPERA_REINICIO_S[0]
            return
        if SCHEMA_INCOMPATIVEL.search(estado["motivo"] or ""):
            return
        if self._ultimo is not None:
            if agora - self._ultimo < self._espera:
                return
            self._espera = min(self._espera * 2, ESPERA_REINICIO_S[1])
        self._ultimo = agora
        try:
            self.api.reiniciar_falhas()
        except Exception as erro:  # noqa: BLE001  (o Connect pode recusar durante um rebalanceamento)
            log.aviso("conector_nao_religado", str(erro))
            return
        self.reinicios += 1
        log.aviso("conector_religado", estado["motivo"] or "", reinicios=self.reinicios)

    def __call__(self) -> list[Amostra]:
        estado = self.api.estado()
        self._cuidar(estado)
        ativo = bool(estado and estado["conector"] == "RUNNING" and estado["tarefas"]
                     and all(t == "RUNNING" for t in estado["tarefas"]))
        return [Amostra("creditpulse_conector_ativo", int(ativo)),
                Amostra("creditpulse_conector_reinicios_total", self.reinicios)]


class Lag:
    """Mensagens que esperam há mais de `ESPERA_S`; um grupo sem offsets fica sem série.

    O Flink só confirma o offset quando um checkpoint termina. A conta de `make streaming-status`
    inclui por isso até 30 s de tráfego já processado: ao vivo, passava de 1.000 com tudo em dia e
    o alerta disparava. Aqui o fim da partição é o de um minuto atrás, o bastante para dois
    checkpoints.
    Um job parado, ou no ar sem avançar, continua aparecendo inteiro.
    """

    ESPERA_S = 60

    def __init__(self, atraso: Callable[..., dict[str, int | None]] = operar.atraso_por_grupo,
                 relogio: Callable[[], float] = time.monotonic) -> None:
        self.atraso, self.relogio = atraso, relogio
        self.fins: dict[tuple[str, int], deque[tuple[float, int]]] = {}

    def _fim(self, topico: str, particao: int, alto: int) -> int:
        agora = self.relogio()
        fins = self.fins.setdefault((topico, particao), deque())
        fins.append((agora, alto))
        while len(fins) > 1 and fins[1][0] <= agora - self.ESPERA_S:
            fins.popleft()
        return fins[0][1]

    def __call__(self) -> list[Amostra]:
        lag = self.atraso([f"flink-{nome}" for nome in operar.ATIVOS], self._fim)
        if all(v is None for v in lag.values()):
            raise RuntimeError("nenhum grupo respondeu")
        return [Amostra("creditpulse_flink_lag_mensagens", v, (grupo,))
                for grupo, v in lag.items() if v is not None]


def ler_checkpoints(flink: operar.Flink) -> list[Amostra]:
    saida = []
    for nome, job in operar.ativos(flink).items():
        if nome not in operar.ATIVOS:
            continue
        ultimo = flink.ultimo_checkpoint(job["jid"])
        inicio_ms = job["start-time"]
        fim_ms = max((ultimo or {}).get("fim_ms") or 0, inicio_ms)
        saida.append(Amostra("creditpulse_flink_checkpoint_em", fim_ms / 1000, (nome,)))
    return saida


# ------------------------------------------------------------------ estado deixado pelos comandos


def ler_reconciliacao() -> list[Amostra]:
    """Vazio sem reconciliação nesta sessão: a de outra sessão não diz nada sobre esta."""
    dados = sessao.ler_estado("reconciliacao")
    if dados is None or dados.get("sessao") != sessao.id_atual():
        return []
    return [Amostra("creditpulse_reconciliacao_em",
                    datetime.fromisoformat(dados["momento"]).timestamp()),
            Amostra("creditpulse_reconciliacao_perdidos", dados["perdidos"]),
            Amostra("creditpulse_reconciliacao_duplicados", dados["duplicados"])]


# Uma carga dura até 60 min; com folga para fechar a regra, 70 min aberta é esquecimento.
LIMITE_REGRA_ABERTA = timedelta(minutes=70)


def ler_firewall(agora: datetime) -> list[Amostra]:
    """1 se o orquestrador deixou a regra ampla aberta há mais de 70 min (inclusive quando morreu
    sem fechar) ou se a exclusão da regra falhou (na hora); sem o arquivo, 0. Nenhuma credencial
    do Azure no monitor."""
    dados = sessao.ler_estado("firewall") or {}
    aberta_em = dados.get("aberta_em")
    esquecida = dados.get("status") == "falha_ao_fechar" or (
        dados.get("status") == "aberta" and aberta_em is not None
        and agora - datetime.fromisoformat(aberta_em) > LIMITE_REGRA_ABERTA)
    return [Amostra("creditpulse_firewall_regra_ampla_aberta", int(esquecida))]


def ler_replay() -> list[Amostra]:
    dados = sessao.ler_estado("replay") or {}
    return [Amostra("creditpulse_replay_em_andamento", int(bool(dados.get("em_andamento"))))]


# ------------------------------------------------------------------ montagem


def montar(dsn_oltp: str, dsn_serving: str, bootstrap: str, registro: str,
           inicio_da_carga: date | None) -> list[Fonte]:
    from connect.connect_api import Connect

    flink = operar.Flink(timeout=10)

    def no_banco(dsn: str, ler: Callable[[Any], list[Amostra]]) -> Callable[[], list[Amostra]]:
        def coletar() -> list[Amostra]:
            with conectar(dsn) as conn:
                return ler(conn)
        return coletar

    return [
        Fonte("latencia", LatenciaPontaAPonta(dsn_oltp, dsn_serving), 10),
        Fonte("captura", LatenciaDaCaptura(dsn_oltp, bootstrap, registro), 5),
        Fonte("serving", no_banco(dsn_serving, lambda c: ler_serving(
            c, datetime.now(UTC), inicio_da_carga))),
        Fonte("oltp", no_banco(dsn_oltp, ler_fonte)),
        Fonte("conector", Conector(Connect(timeout=10))),
        Fonte("lag", Lag()),
        # Mais curto que os outros: o alerta compara a idade do checkpoint com dois intervalos de
        # 30 s, e a espera da coleta e da raspagem soma nela.
        Fonte("checkpoints", lambda: ler_checkpoints(flink), 5),
        Fonte("reconciliacao", ler_reconciliacao),
        Fonte("replay", ler_replay, 5),
        Fonte("firewall", lambda: ler_firewall(datetime.now(UTC)), 30),
    ]
