"""Máquina de estados do envio: no máximo uma mensagem por alerta e por resumo.

O alerta é reservado (`enviando`) numa transação curta antes do pedido ao canal; só a reserva
bem-sucedida envia. Reentrega do Event Grid e releitura do relay caem em `duplicata_ignorada`.
Se não dá para saber se a mensagem saiu, o alerta fica `falhou` com `envio_incerto` e só volta
por decisão do operador. O resumo de fechamento segue o mesmo padrão em `serving.resumo_envio`,
com `pg_advisory_xact_lock` pela data para numerar os complementos sem corrida.

A função é a única escritora das colunas de envio de `serving.alerta` e de `serving.resumo_envio`,
com o papel `alerta_envio`.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

import discord
import mensagem
from registro import Log, mascarar_webhook

TIPO_ALERTA = "br.creditpulse.alerta.v1"
TIPO_RESUMO = "br.creditpulse.alerta.resumo.v1"
ESPERA_LINHA_S = 20.0
INTERVALO_LINHA_S = 1.0
RESERVA_PRESA_MIN = 2
PENDENTE_ABANDONADO_MIN = 12
# Namespace fixo do UUID v5 dos resumos: o mesmo dia e complemento dão sempre o mesmo id.
NAMESPACE_RESUMO = uuid.UUID("6f1c8a52-3d1e-5b7a-9c40-2a8e5f0d1b37")
CHAVE_LOCK_RESUMO = 4_000_000  # + ordinal da data: um lock por dia simulado
# Raízes do Postgres do Azure (DigiCert Global Root G2 e Microsoft RSA Root CA 2017).
CERTIFICADOS = str(Path(__file__).resolve().parent / "certificados" / "raiz-postgres-azure.pem")
OBRIGATORIAS = ("DISCORD_WEBHOOK_URL", "PG_HOST", "PG_BANCO_SERVING", "PG_ALERTA_ENVIO_USUARIO",
                "PG_ALERTA_ENVIO_SENHA")

log = Log()

Conectar = Callable[[], psycopg.Connection]
Enviar = Callable[[Mapping[str, Any]], discord.Resultado]
Dormir = Callable[[float], None]


class LinhaAusente(Exception):
    """O alerta ainda não está no `serving`: a invocação falha e o Event Grid reentrega."""


class ConfiguracaoAusente(Exception):
    """Falta variável de configuração: nada é enviado."""


class EventoInvalido(ValueError):
    """O evento não segue o contrato do Event Grid."""


def faltando(ambiente: Mapping[str, str]) -> list[str]:
    return [nome for nome in OBRIGATORIAS if not ambiente.get(nome)]


def dsn(ambiente: Mapping[str, str]) -> str:
    """Conexão TLS com validação do certificado do servidor (nome e cadeia)."""
    falta = faltando(ambiente)
    if falta:
        raise ConfiguracaoAusente(", ".join(falta))
    sslmode = ambiente.get("PG_SSLMODE") or "verify-full"
    partes = {
        "host": ambiente["PG_HOST"],
        "port": ambiente.get("PG_PORTA", "5432"),
        "dbname": ambiente["PG_BANCO_SERVING"],
        "user": ambiente["PG_ALERTA_ENVIO_USUARIO"],
        "password": ambiente["PG_ALERTA_ENVIO_SENHA"],
        "sslmode": sslmode,
        "application_name": "creditpulse-funcao-alertas",
        "connect_timeout": "10",
    }
    if sslmode == "verify-full":
        partes["sslrootcert"] = ambiente.get("PG_SSLROOTCERT") or CERTIFICADOS
    return make_conninfo(**partes)


# ---------------------------------------------------------------- evento


@dataclass(frozen=True)
class Pedido:
    tipo: str
    reenvio: bool
    incluir_incertos: bool
    alerta_id: str | None = None
    data_referencia: date | None = None
    alerta_ids: Sequence[str] = field(default_factory=tuple)


def ler_evento(evento: Mapping[str, Any]) -> Pedido:
    tipo = evento.get("type")
    dados = evento.get("data") or {}
    if not isinstance(dados, Mapping):
        raise EventoInvalido("data precisa ser um objeto")
    reenvio = bool(dados.get("reenvio", False))
    incertos = bool(dados.get("incluir_incertos", False)) and reenvio
    try:
        if tipo == TIPO_ALERTA:
            alerta_id = str(uuid.UUID(str(dados["alerta_id"])))
            return Pedido(tipo, reenvio, incertos, alerta_id=alerta_id)
        if tipo == TIPO_RESUMO:
            ids = tuple(str(uuid.UUID(str(i))) for i in dados["alerta_ids"])
            if not ids:
                raise EventoInvalido("resumo sem alertas")
            return Pedido(tipo, reenvio, incertos,
                          data_referencia=date.fromisoformat(str(dados["data_referencia"])),
                          alerta_ids=ids)
    except (KeyError, ValueError, TypeError) as erro:
        raise EventoInvalido(f"evento fora do contrato: {erro.__class__.__name__}") from erro
    raise EventoInvalido(f"tipo de evento desconhecido: {tipo}")


def _condicao_reserva(pedido: Pedido) -> tuple[str, list[Any]]:
    """`pendente` sempre; `falhou` só no reenvio; `envio_incerto` só com o pedido explícito."""
    return (
        "(status_envio = 'pendente' OR (%s AND status_envio = 'falhou' "
        "AND (motivo IS DISTINCT FROM 'envio_incerto' OR %s)))",
        [pedido.reenvio, pedido.incluir_incertos],
    )


# ---------------------------------------------------------------- alerta individual

_COLUNAS_ALERTA = ("alerta_id::TEXT AS alerta_id, tipo, severidade, entidade_tipo, entidade_id, "
                   "descricao, metricas, versao_regra, janela_inicio, janela_fim, detectado_em")


def _reservar_alerta(conn: psycopg.Connection, pedido: Pedido) -> dict[str, Any] | None:
    condicao, valores = _condicao_reserva(pedido)
    with conn.transaction():
        return conn.execute(
            "UPDATE serving.alerta SET status_envio = 'enviando', reservado_em = now(), "
            "tentativas = tentativas + 1, motivo = NULL "
            f"WHERE alerta_id = %s AND tipo <> 'FAIXA_ATRASO' AND {condicao} "
            f"RETURNING {_COLUNAS_ALERTA}",
            [pedido.alerta_id, *valores],
        ).fetchone()


def _status_alertas(conn: psycopg.Connection, ids: Sequence[str]) -> dict[str, tuple[str, Any]]:
    linhas = conn.execute(
        "SELECT alerta_id::TEXT AS alerta_id, status_envio, motivo FROM serving.alerta "
        "WHERE alerta_id = ANY(%s::UUID[])", [list(ids)],
    ).fetchall()
    return {linha["alerta_id"]: (linha["status_envio"], linha["motivo"]) for linha in linhas}


def _esperar_linhas(conn: psycopg.Connection, ids: Sequence[str], rotulo: dict[str, Any],
                    dormir: Dormir, espera_s: float) -> dict[str, tuple[str, Any]]:
    """Espera o `espelho` gravar os alertas (os dois leem o mesmo tópico em paralelo)."""
    inicio = time.monotonic()
    avisou = False
    while True:
        status = _status_alertas(conn, ids)
        if len(status) == len(ids):
            return status
        if time.monotonic() - inicio >= espera_s:
            log.aviso("linha_ausente", "o alerta não chegou ao serving: o Event Grid reentrega",
                      ausentes=len(ids) - len(status), espera_s=espera_s, **rotulo)
            raise LinhaAusente(f"{len(ids) - len(status)} alerta(s) ausente(s)")
        if not avisou:
            log.info("aguardando_linha", ausentes=len(ids) - len(status), **rotulo)
            avisou = True
        dormir(INTERVALO_LINHA_S)


def _motivo(resultado: discord.Resultado) -> str | None:
    """O motivo vai para o banco: sem URL do webhook e no tamanho da coluna."""
    return mascarar_webhook(resultado.motivo)[:200] if resultado.motivo else None


def _marcar_alertas(conn: psycopg.Connection, ids: Sequence[str],
                    resultado: discord.Resultado) -> None:
    with conn.transaction():
        if resultado.enviado:
            conn.execute(
                "UPDATE serving.alerta SET status_envio = 'enviado', enviado_em = %s, "
                "mensagem_id = %s, motivo = NULL "
                "WHERE alerta_id = ANY(%s::UUID[]) AND status_envio = 'enviando'",
                [resultado.enviado_em, resultado.mensagem_id, list(ids)],
            )
        else:
            conn.execute(
                "UPDATE serving.alerta SET status_envio = 'falhou', motivo = %s "
                "WHERE alerta_id = ANY(%s::UUID[]) AND status_envio = 'enviando'",
                [_motivo(resultado), list(ids)],
            )


def enviar_alerta(conn: psycopg.Connection, pedido: Pedido, enviar: Enviar,
                  dormir: Dormir = time.sleep, espera_s: float = ESPERA_LINHA_S) -> str:
    rotulo = {"alerta_id": pedido.alerta_id}
    _esperar_linhas(conn, [pedido.alerta_id], rotulo, dormir, espera_s)
    linha = _reservar_alerta(conn, pedido)
    if linha is None:
        status, motivo = _status_alertas(conn, [pedido.alerta_id])[pedido.alerta_id]
        log.info("duplicata_ignorada", status_envio=status, motivo=motivo,
                 reenvio=pedido.reenvio, **rotulo)
        return "duplicata_ignorada"
    log.info("alerta_reservado", tipo=linha["tipo"], reenvio=pedido.reenvio, **rotulo)
    try:
        corpo = mensagem.corpo_alerta(linha)
    except mensagem.MensagemInvalida as erro:
        resultado = discord.Resultado("falhou", 0, motivo=f"mensagem_invalida: {erro}"[:200])
    else:
        resultado = enviar(corpo)
    _marcar_alertas(conn, [pedido.alerta_id], resultado)
    return _registrar_resultado(resultado, rotulo)


def _registrar_resultado(resultado: discord.Resultado, rotulo: dict[str, Any]) -> str:
    if resultado.enviado:
        log.info("alerta_enviado", mensagem_id=resultado.mensagem_id,
                 tentativas=resultado.tentativas, **rotulo)
        return "enviado"
    log.aviso("alerta_falhou", motivo=_motivo(resultado), tentativas=resultado.tentativas, **rotulo)
    return "falhou"


# ---------------------------------------------------------------- resumo de fechamento


def resumo_id(data_referencia: date, complemento: int) -> str:
    return str(uuid.uuid5(NAMESPACE_RESUMO, f"{data_referencia.isoformat()}:{complemento}"))


def _saldo(metricas: Mapping[str, Any] | None) -> Decimal:
    try:
        return Decimal(str((metricas or {}).get("saldo_devedor", "0")))
    except ArithmeticError:
        return Decimal("0")


def _reservar_resumo(conn: psycopg.Connection, pedido: Pedido) -> tuple[str, int,
                                                                         list[dict[str, Any]]]:
    """Numa transação com lock pela data: escolhe os alertas que ainda podem sair e os reserva."""
    condicao, valores = _condicao_reserva(pedido)
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)",
                     [CHAVE_LOCK_RESUMO + pedido.data_referencia.toordinal()])
        linhas = conn.execute(
            "SELECT alerta_id::TEXT AS alerta_id, entidade_id, metricas FROM serving.alerta "
            f"WHERE alerta_id = ANY(%s::UUID[]) AND tipo = 'FAIXA_ATRASO' AND {condicao} "
            "ORDER BY alerta_id FOR UPDATE",
            [list(pedido.alerta_ids), *valores],
        ).fetchall()
        if not linhas:
            return "", 0, []
        (complemento,) = conn.execute(
            "SELECT count(*) FROM serving.resumo_envio WHERE data_referencia = %s",
            [pedido.data_referencia],
        ).fetchone().values()
        identificador = resumo_id(pedido.data_referencia, complemento)
        saldo_total = sum((_saldo(linha["metricas"]) for linha in linhas), Decimal("0"))
        conn.execute(
            "INSERT INTO serving.resumo_envio (resumo_id, data_referencia, complemento, "
            "qtd_contratos, saldo_total, status_envio, reservado_em, tentativas) "
            "VALUES (%s, %s, %s, %s, %s, 'enviando', now(), 1)",
            [identificador, pedido.data_referencia, complemento, len(linhas), saldo_total],
        )
        conn.execute(
            "UPDATE serving.alerta SET status_envio = 'enviando', reservado_em = now(), "
            "tentativas = tentativas + 1, motivo = NULL, resumo_id = %s "
            "WHERE alerta_id = ANY(%s::UUID[])",
            [identificador, [linha["alerta_id"] for linha in linhas]],
        )
    return identificador, complemento, linhas


def _segmentos(conn: psycopg.Connection, contratos: Iterable[str]) -> list[mensagem.Segmento]:
    ids = [int(c) for c in contratos if str(c).isdigit()]
    linhas = conn.execute(
        "SELECT modalidade, uf, count(*) AS qtd FROM serving.posicao_contrato "
        "WHERE contrato_id = ANY(%s::BIGINT[]) GROUP BY modalidade, uf "
        "ORDER BY count(*) DESC, modalidade, uf", [ids],
    ).fetchall()
    return [mensagem.Segmento(linha["modalidade"], linha["uf"], linha["qtd"]) for linha in linhas]


def _marcar_resumo(conn: psycopg.Connection, identificador: str,
                   resultado: discord.Resultado) -> None:
    with conn.transaction():
        if resultado.enviado:
            conn.execute(
                "UPDATE serving.resumo_envio SET status_envio = 'enviado', enviado_em = %s, "
                "mensagem_id = %s, motivo = NULL WHERE resumo_id = %s",
                [resultado.enviado_em, resultado.mensagem_id, identificador],
            )
        else:
            conn.execute(
                "UPDATE serving.resumo_envio SET status_envio = 'falhou', motivo = %s "
                "WHERE resumo_id = %s", [_motivo(resultado), identificador],
            )


def enviar_resumo(conn: psycopg.Connection, pedido: Pedido, enviar: Enviar,
                  dormir: Dormir = time.sleep, espera_s: float = ESPERA_LINHA_S) -> str:
    rotulo = {"data_referencia": pedido.data_referencia.isoformat(),
              "qtd_evento": len(pedido.alerta_ids)}
    _esperar_linhas(conn, pedido.alerta_ids, rotulo, dormir, espera_s)
    identificador, complemento, linhas = _reservar_resumo(conn, pedido)
    if not linhas:
        log.info("duplicata_ignorada", "nenhum alerta do resumo pode sair", reenvio=pedido.reenvio,
                 **rotulo)
        return "duplicata_ignorada"
    ids = [linha["alerta_id"] for linha in linhas]
    rotulo = {**rotulo, "resumo_id": identificador, "complemento": complemento}
    log.info("alerta_reservado", qtd_contratos=len(ids), alerta_ids=ids, reenvio=pedido.reenvio,
             **rotulo)
    contratos = sorted(
        (mensagem.ContratoResumo(str(linha["entidade_id"]), _saldo(linha["metricas"]))
         for linha in linhas),
        key=lambda c: (-c.saldo, c.contrato_id),
    )
    resumo = mensagem.Resumo(
        resumo_id=identificador, data_referencia=pedido.data_referencia, complemento=complemento,
        qtd_contratos=len(ids), saldo_total=sum((c.saldo for c in contratos), Decimal("0")),
        segmentos=_segmentos(conn, (c.contrato_id for c in contratos)), contratos=contratos,
    )
    try:
        corpo = mensagem.corpo_resumo(resumo)
    except mensagem.MensagemInvalida as erro:
        resultado = discord.Resultado("falhou", 0, motivo=f"mensagem_invalida: {erro}"[:200])
    else:
        resultado = enviar(corpo)
    _marcar_resumo(conn, identificador, resultado)
    _marcar_alertas(conn, ids, resultado)
    return _registrar_resultado(resultado, rotulo)


# ---------------------------------------------------------------- entrada


def processar(evento: Mapping[str, Any], conectar: Conectar, enviar: Enviar,
              dormir: Dormir = time.sleep, espera_s: float = ESPERA_LINHA_S) -> str:
    """Trata um evento do Event Grid; levanta `LinhaAusente` para o Event Grid reentregar."""
    pedido = ler_evento(evento)
    log.info("evento_recebido", evento_id=evento.get("id"), tipo_evento=pedido.tipo,
             reenvio=pedido.reenvio, alerta_id=pedido.alerta_id,
             data_referencia=pedido.data_referencia.isoformat() if pedido.data_referencia else None)
    with conectar() as conn:
        _preparar(conn)
        if pedido.tipo == TIPO_ALERTA:
            return enviar_alerta(conn, pedido, enviar, dormir, espera_s)
        return enviar_resumo(conn, pedido, enviar, dormir, espera_s)


def _preparar(conn: psycopg.Connection) -> None:
    # Cada `transaction()` é uma transação de verdade: a reserva fica gravada antes do envio.
    conn.autocommit = True
    conn.row_factory = dict_row


def _varrer(conn: psycopg.Connection) -> tuple[list[dict[str, Any]], ...]:
    presos = conn.execute(
        "UPDATE serving.alerta SET status_envio = 'falhou', motivo = 'envio_incerto' "
        "WHERE status_envio = 'enviando' AND reservado_em < now() - make_interval(mins => %s) "
        "RETURNING alerta_id::TEXT AS alerta_id, resumo_id::TEXT AS resumo_id",
        [RESERVA_PRESA_MIN],
    ).fetchall()
    resumos = conn.execute(
        "UPDATE serving.resumo_envio SET status_envio = 'falhou', motivo = 'envio_incerto' "
        "WHERE status_envio = 'enviando' AND reservado_em < now() - make_interval(mins => %s) "
        "RETURNING resumo_id::TEXT AS resumo_id",
        [RESERVA_PRESA_MIN],
    ).fetchall()
    abandonados = conn.execute(
        "UPDATE serving.alerta SET status_envio = 'falhou', motivo = 'nao_entregue' "
        "WHERE status_envio = 'pendente' AND gravado_em < now() - make_interval(mins => %s) "
        "RETURNING alerta_id::TEXT AS alerta_id",
        [PENDENTE_ABANDONADO_MIN],
    ).fetchall()
    return presos, resumos, abandonados


def varrer(conectar: Conectar) -> dict[str, int]:
    """Reserva presa vira `envio_incerto`; `pendente` que o Event Grid abandonou, `nao_entregue`."""
    with conectar() as conn:
        _preparar(conn)
        with conn.transaction():
            presos, resumos, abandonados = _varrer(conn)
    for linha in presos:
        log.aviso("alerta_varrido", motivo="envio_incerto", alerta_id=linha["alerta_id"],
                  resumo_id=linha["resumo_id"])
    for linha in resumos:
        log.aviso("alerta_varrido", motivo="envio_incerto", resumo_id=linha["resumo_id"])
    for linha in abandonados:
        log.aviso("alerta_varrido", motivo="nao_entregue", alerta_id=linha["alerta_id"])
    contagem = {"envio_incerto": len(presos), "resumos_incertos": len(resumos),
                "nao_entregue": len(abandonados)}
    log.info("varredura_concluida", **contagem)
    return contagem
