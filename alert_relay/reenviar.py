"""Republica no Event Grid os alertas que falharam, com `reenvio = true`.

Uso: python -m alert_relay.reenviar [--alerta ID] [--incluir-incertos] [--forcar-teste]

- sem `--alerta`: um evento por alerta individual `falhou` e um resumo por dia com `FAIXA_ATRASO`
  `falhou` (no máximo 500 por evento);
- `--alerta ID`: só esse alerta (um `FAIXA_ATRASO` vai num resumo só com ele);
- `--incluir-incertos`: inclui os `falhou` com `motivo = envio_incerto` (decisão do operador, depois
  de olhar o canal); sem a opção, eles ficam de fora;
- `--forcar-teste` (só com `--alerta`): publica o id pedido qualquer que seja o status, inclusive
  `enviado`, para provar que a Function o ignora; o log registra que é um teste.

Lê o `serving` com a conexão de administrador do `.env` (`status_envio` e `motivo` ficam fora dos
papéis de leitura), numa transação só de leitura: o comando nunca grava no banco. Quem decide se o
alerta sai é a Function. Saída: 0 sucesso, 1 falha, 2 pré-condição.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import date
from typing import Any

from alert_relay.buffer import EventoAlerta, EventoResumo, Lido, data_referencia
from alert_relay.log_json import Log
from alert_relay.publicador import Publicador, cliente_event_grid

MAX_ALERTAS = 500
OBRIGATORIAS = ("EVENTGRID_TOPICO_ENDPOINT", "RELAY_SP_TENANT_ID", "RELAY_SP_CLIENT_ID",
                "RELAY_SP_CLIENT_SECRET")
_COLUNAS = ("alerta_id::TEXT AS alerta_id, tipo, metricas, detectado_em, status_envio, motivo")

log = Log()


class PreCondicao(Exception):
    pass


def selecionar(conn: Any, alerta: str | None = None, incluir_incertos: bool = False,
               forcar_teste: bool = False) -> list[EventoAlerta | EventoResumo]:
    """Os eventos a republicar, montados a partir do `serving` (só leitura)."""
    if forcar_teste and not alerta:
        raise PreCondicao("--forcar-teste exige --alerta")
    conn.read_only = True
    if alerta:
        linhas = conn.execute(f"SELECT {_COLUNAS} FROM serving.alerta WHERE alerta_id = %s",
                              [alerta]).fetchall()
        if not linhas:
            raise PreCondicao(f"alerta {alerta} não existe no serving")
        if not forcar_teste:
            linhas = [x for x in linhas if _reenviavel(x, incluir_incertos)]
    else:
        linhas = [x for x in conn.execute(
            f"SELECT {_COLUNAS} FROM serving.alerta WHERE status_envio = 'falhou' "
            "ORDER BY detectado_em, alerta_id").fetchall() if _reenviavel(x, incluir_incertos)]
    conn.rollback()
    return montar(linhas)


def _reenviavel(linha: dict[str, Any], incluir_incertos: bool) -> bool:
    if linha["status_envio"] != "falhou":
        return False
    return incluir_incertos or linha["motivo"] != "envio_incerto"


def montar(linhas: Sequence[dict[str, Any]]) -> list[EventoAlerta | EventoResumo]:
    eventos: list[EventoAlerta | EventoResumo] = []
    por_dia: dict[date, list[dict[str, Any]]] = defaultdict(list)
    for linha in linhas:
        if linha["tipo"] == "FAIXA_ATRASO":
            por_dia[data_referencia(linha)].append(linha)
        else:
            eventos.append(EventoAlerta(Lido(linha, -1, -1)))
    for dia in sorted(por_dia):
        grupo = por_dia[dia]
        for inicio in range(0, len(grupo), MAX_ALERTAS):
            parte = grupo[inicio:inicio + MAX_ALERTAS]
            eventos.append(EventoResumo(dia, tuple(x["alerta_id"] for x in parte),
                                        max(x["detectado_em"] for x in parte), "reenvio"))
    return eventos


def reenviar(eventos: Sequence[EventoAlerta | EventoResumo], publicador: Publicador,
             incluir_incertos: bool, forcar_teste: bool) -> int:
    if forcar_teste:
        log.aviso("reenvio_teste", "teste de duplicidade: o alerta é publicado qualquer que seja "
                  "o status, e a Function precisa ignorá-lo se já foi enviado",
                  alerta_ids=[e.lido.alerta_id if isinstance(e, EventoAlerta) else e.alerta_ids
                              for e in eventos])
    publicados = 0
    for evento in eventos:
        if publicador.publicar(evento, reenvio=True, incluir_incertos=incluir_incertos):
            publicados += 1
    log.info("reenvio_concluido", eventos=len(eventos), publicados=publicados,
             incluir_incertos=incluir_incertos, forcar_teste=forcar_teste)
    return 0 if publicados == len(eventos) else 1


def main(argv: list[str] | None = None,
         conectar: Callable[[], Any] | None = None,
         enviar: Callable[[Sequence[dict[str, Any]]], None] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m alert_relay.reenviar")
    parser.add_argument("--alerta")
    parser.add_argument("--incluir-incertos", action="store_true")
    parser.add_argument("--forcar-teste", action="store_true")
    args = parser.parse_args(argv)
    if args.forcar_teste and not args.alerta:
        log.erro("pre_condicao", "--forcar-teste exige --alerta")
        return 2
    if enviar is None:
        from db.conexao import ler_env

        ambiente = {**ler_env(), **os.environ}
        faltando = [nome for nome in OBRIGATORIAS if not ambiente.get(nome)]
        if faltando:
            log.erro("pre_condicao", "variáveis ausentes: rode `make env`", variaveis=faltando)
            return 2
        enviar = cliente_event_grid(ambiente["EVENTGRID_TOPICO_ENDPOINT"],
                                    ambiente["RELAY_SP_TENANT_ID"],
                                    ambiente["RELAY_SP_CLIENT_ID"],
                                    ambiente["RELAY_SP_CLIENT_SECRET"])
    if conectar is None:
        import psycopg
        from psycopg.rows import dict_row

        from db.conexao import PreCondicao as SemEnv
        from db.conexao import dsn_admin_serving

        try:
            dsn = dsn_admin_serving()
        except SemEnv as erro:
            log.erro("pre_condicao", str(erro))
            return 2

        def conectar() -> Any:
            return psycopg.connect(dsn, row_factory=dict_row)

    try:
        with conectar() as conn:
            eventos = selecionar(conn, args.alerta, args.incluir_incertos, args.forcar_teste)
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    if not eventos:
        log.info("nada_a_reenviar", alerta_id=args.alerta, incluir_incertos=args.incluir_incertos)
        return 0
    # Sem laço infinito no comando: até 5 tentativas por evento.
    falhas = {"n": 0}

    def ativo() -> bool:
        falhas["n"] += 1
        return falhas["n"] < 5

    def publicou(_tipo: str) -> None:
        falhas["n"] = 0

    publicador = Publicador(enviar, ativo=ativo, ao_publicar=publicou)
    return reenviar(eventos, publicador, args.incluir_incertos, args.forcar_teste)


if __name__ == "__main__":
    sys.exit(main())
