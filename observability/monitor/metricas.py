"""Publicação das métricas: cada fonte guarda a última leitura boa, com prazo de validade.

Uma fonte que falha, trava ou passa do prazo deixa de publicar as séries dela, e o painel mostra
"sem dado" em vez de um número velho. `creditpulse_saude_coleta_ok` diz qual fonte parou.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric

from flink.log_json import Log

log = Log("monitor-saude")

COLETA_OK = "creditpulse_saude_coleta_ok"

# nome → (rótulos, descrição). Nenhum rótulo leva CPF, contrato, host ou segredo, nem se chama `job`
# ou `instance`, que são os da raspagem do Prometheus.
METRICAS: dict[str, tuple[tuple[str, ...], str]] = {
    "creditpulse_e2e_latencia_segundos": (
        ("quantil",), "Do commit no oltp até a linha no serving, últimos 5 min"),
    "creditpulse_e2e_amostras": ((), "Amostras da latência ponta a ponta na janela"),
    "creditpulse_cdc_latencia_segundos": (
        ("quantil",), "Do commit até o tópico da captura, medida pela sonda, últimos 5 min"),
    "creditpulse_serving_atualizado_em": (("tabela",), "Instante da última gravação na tabela"),
    "creditpulse_reconciliacao_em": ((), "Instante da última reconciliação da sessão"),
    "creditpulse_reconciliacao_perdidos": ((), "Eventos perdidos na última reconciliação"),
    "creditpulse_reconciliacao_duplicados": ((), "Chaves repetidas na última reconciliação"),
    "creditpulse_carga_diaria_concluida_em": (("tabela",), "Instante da última carga diária"),
    "creditpulse_carga_diaria_atrasada": ((), "1 se passou das 8h de Brasília sem a carga do dia"),
    "creditpulse_carga_diaria_ultima_estado": (
        ("status",), "1 no estado da execução mais recente da carga diária"),
    "creditpulse_carga_diaria_dias_processados": (
        (), "Dias simulados lidos pela última carga concluída (0 sem dia novo)"),
    "creditpulse_flink_lag_mensagens": (
        ("grupo",), "Mensagens à espera há mais de 1 min por grupo, sem os marcadores"),
    "creditpulse_flink_checkpoint_em": (
        ("job_name",), "Instante do último checkpoint concluído ou, sem nenhum, do início do job"),
    "creditpulse_fonte_ultima_gravacao_em": ((), "Instante da última gravação no oltp"),
    "creditpulse_envios_alertas": (("status",), "Alertas por situação de envio"),
    "creditpulse_conector_ativo": ((), "1 se o conector e a tarefa estão em RUNNING"),
    "creditpulse_conector_reinicios_total": ((), "Reinícios automáticos da tarefa do conector"),
    "creditpulse_replay_em_andamento": ((), "1 durante um replay"),
    "creditpulse_firewall_regra_ampla_aberta": (
        (), "1 se a regra ampla da carga diária está aberta há mais de 70 min"),
    COLETA_OK: (("fonte",), "1 se a última coleta da fonte funcionou e está no prazo"),
}


@dataclass(frozen=True)
class Amostra:
    metrica: str
    valor: float
    rotulos: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        esperados = METRICAS[self.metrica][0]  # KeyError: métrica fora do contrato
        if len(esperados) != len(self.rotulos):
            raise ValueError(f"{self.metrica} pede os rótulos {esperados}")


@dataclass
class Fonte:
    """Uma origem de dados, com o próprio laço: a falha de uma não atrasa as outras."""

    nome: str
    coletar: Callable[[], Iterable[Amostra]]
    intervalo_s: float = 15
    _amostras: list[Amostra] = field(default_factory=list, repr=False)
    _lida_em: float | None = field(default=None, repr=False)
    _falhando: bool = field(default=False, repr=False)

    @property
    def validade_s(self) -> float:
        return max(60.0, 3 * self.intervalo_s)


class Painel:
    """O coletor do Prometheus: junta as fontes no momento da raspagem."""

    def __init__(self, fontes: Iterable[Fonte],
                 relogio: Callable[[], float] = time.monotonic) -> None:
        self.fontes = list(fontes)
        self._relogio = relogio
        self._trava = threading.Lock()
        self._batida = relogio()
        self.registro = CollectorRegistry()
        self.registro.register(self)

    def coletar(self, fonte: Fonte) -> bool:
        try:
            amostras = list(fonte.coletar())
        except Exception as erro:  # noqa: BLE001  (uma fonte fora não derruba o monitor)
            with self._trava:
                primeira, fonte._falhando = not fonte._falhando, True
                fonte._amostras, fonte._lida_em = [], None
                self._batida = self._relogio()
            if primeira:  # só na mudança: um banco fora por horas não enche o log
                # Só o tipo: a mensagem de um erro de conexão traz host e usuário.
                log.erro("coleta_falhou", fonte=fonte.nome, causa=type(erro).__name__)
            return False
        with self._trava:
            voltou, fonte._falhando = fonte._falhando, False
            fonte._amostras, fonte._lida_em = amostras, self._relogio()
            self._batida = fonte._lida_em
        if voltou:
            log.info("coleta_voltou", fonte=fonte.nome)
        return True

    def em_dia(self, fonte: Fonte) -> bool:
        return (fonte._lida_em is not None
                and self._relogio() - fonte._lida_em <= fonte.validade_s)

    def vivo(self, limite_s: float = 60) -> bool:
        """Se algum laço rodou há pouco, com sucesso ou não."""
        with self._trava:
            return self._relogio() - self._batida <= limite_s

    def collect(self) -> Iterator[Metric]:
        with self._trava:
            amostras = [a for f in self.fontes if self.em_dia(f) for a in f._amostras]
            amostras += [Amostra(COLETA_OK, 1 if self.em_dia(f) else 0, (f.nome,))
                         for f in self.fontes]
        por_nome: dict[str, list[Amostra]] = {}
        for a in amostras:
            por_nome.setdefault(a.metrica, []).append(a)
        for nome, lista in por_nome.items():
            rotulos, ajuda = METRICAS[nome]
            classe = CounterMetricFamily if nome.endswith("_total") else GaugeMetricFamily
            familia = classe(nome, ajuda, labels=rotulos)
            for a in lista:
                familia.add_metric(a.rotulos, a.valor)
            yield familia

    def describe(self) -> list[Metric]:
        return []  # sem isto, o registro chamaria `collect` no cadastro

    def texto(self) -> bytes:
        return generate_latest(self.registro)


def servidor(painel: Painel, porta: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 (API do http.server)
            if self.path == "/metrics":
                corpo, tipo, codigo = painel.texto(), CONTENT_TYPE_LATEST, 200
            elif self.path == "/health":
                vivo = painel.vivo()
                corpo, tipo = (b"ok" if vivo else b"laco parado"), "text/plain"
                codigo = 200 if vivo else 503
            else:
                corpo, tipo, codigo = b"nao encontrado", "text/plain", 404
            self.send_response(codigo)
            self.send_header("Content-Type", tipo)
            self.send_header("Content-Length", str(len(corpo)))
            self.end_headers()
            self.wfile.write(corpo)

        def log_message(self, *args: object) -> None:  # silencia o log de acesso em texto
            return

    return ThreadingHTTPServer(("0.0.0.0", porta), Handler)
