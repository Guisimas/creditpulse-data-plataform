"""Carga histórica determinística (FR-019 a FR-027; research R14).

Um dia simulado por transação: originação (clientes, propostas, contratos e parcelas, por COPY e
com chaves explícitas), pagamentos do dia e fechamento. Reiniciar continua de
`max(data_referencia) + 1`. Como as chaves e os sorteios dependem só da semente, do dia e do
estado no início do dia, uma carga interrompida e retomada termina igual a uma carga direta.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from datetime import date, timedelta
from typing import Any

import psycopg

from simulator.banco import Banco, copiar
from simulator.carteira import aplicar_pagamentos, clientes_elegiveis, parcelas_em_aberto
from simulator.configuracao import fim_do_historico, hash_config, validar_produtos
from simulator.dominio import price
from simulator.dominio.atraso import pagamentos_do_dia
from simulator.dominio.clientes import NovoCliente
from simulator.dominio.propostas import Originador, PlanoProposta
from simulator.fechamento import fechar_dia, ultimo_dia_fechado
from simulator.log_json import Log

TABELAS_CORE = (
    "cliente", "produto", "proposta", "contrato", "parcela", "pagamento",
    "calendario_operacional",
)
SEQUENCIAS = {
    "cliente": "cliente_id",
    "proposta": "proposta_id",
    "contrato": "contrato_id",
    "parcela": "parcela_id",
    "pagamento": "pagamento_id",
}
INSTRUCAO_LIMPEZA = "rode `make seed LIMPAR=1` para apagar os dados e carregar de novo"


class CargaRecusada(Exception):
    """Banco com dados de outra carga (FR-027) ou sem histórico: saída 2."""


def limpar(dsn_admin: str, log: Log | None = None) -> None:
    """Apaga o `core` (exceto `produto`) e o schema `simulador`, zerando as sequências."""
    with psycopg.connect(dsn_admin, autocommit=True) as conn:
        conn.execute(
            "TRUNCATE core.pagamento, core.parcela, core.contrato, core.proposta, core.cliente, "
            "core.calendario_operacional, simulador.execucao, simulador.progresso "
            "RESTART IDENTITY"
        )
    (log or Log()).info("banco_limpo", tabelas="core (exceto produto), simulador")


def produtos(conn: psycopg.Connection) -> dict[str, int]:
    return dict(conn.execute("SELECT modalidade, produto_id FROM core.produto").fetchall())


def conferir_execucao(conn: psycopg.Connection, cfg: Mapping[str, Any]) -> date | None:
    """Registra a carga nova ou confere a retomada; devolve o último dia fechado."""
    linhas = conn.execute(
        "SELECT modalidade, taxa_min_mensal, taxa_max_mensal, prazo_max_meses FROM core.produto"
    ).fetchall()
    validar_produtos(cfg, linhas)
    registro = conn.execute(
        "SELECT semente, hash_config FROM simulador.execucao WHERE id = 1"
    ).fetchone()
    tem_dados = conn.execute(
        "SELECT EXISTS (SELECT 1 FROM core.cliente) "
        "OR EXISTS (SELECT 1 FROM core.calendario_operacional)"
    ).fetchone()[0]
    esperado = (cfg["semente"], hash_config(cfg))
    if registro is None:
        if tem_dados:
            raise CargaRecusada(f"o banco já tem dados sem registro de carga; {INSTRUCAO_LIMPEZA}")
        conn.execute(
            "INSERT INTO simulador.execucao (id, semente, hash_config, data_inicio) "
            "VALUES (1, %s, %s, %s)",
            (*esperado, cfg["historico"]["data_inicio"]),
        )
        return None
    if tuple(registro) != esperado:
        raise CargaRecusada(
            f"o banco tem uma carga de outra semente ou configuração "
            f"(semente {registro[0]}); {INSTRUCAO_LIMPEZA}"
        )
    return ultimo_dia_fechado(conn)


def _proximos_ids(conn: psycopg.Connection) -> dict[str, int]:
    consulta = ", ".join(
        f"(SELECT coalesce(max({coluna}), 0) + 1 FROM core.{tabela})"
        for tabela, coluna in SEQUENCIAS.items()
    )
    return dict(zip(SEQUENCIAS, conn.execute(f"SELECT {consulta}").fetchone(), strict=True))


def _avancar_sequencias(conn: psycopg.Connection) -> None:
    for tabela, coluna in SEQUENCIAS.items():
        conn.execute(
            f"SELECT setval(pg_get_serial_sequence('core.{tabela}', '{coluna}'), "
            f"greatest(max({coluna}), 1), max({coluna}) IS NOT NULL) FROM core.{tabela}"
        )


def gravar_originacao(
    conn: psycopg.Connection,
    plano: list[PlanoProposta],
    ids: dict[str, int],
    produto_id: Mapping[str, int],
) -> dict[str, int]:
    clientes, propostas, contratos, parcelas = [], [], [], []
    id_por_cpf: dict[str, int] = {}
    for p in plano:
        if isinstance(p.cliente, NovoCliente):
            c = p.cliente
            if c.cpf not in id_por_cpf:
                id_por_cpf[c.cpf] = ids["cliente"] + len(clientes)
                clientes.append([
                    id_por_cpf[c.cpf], c.cpf, c.nome, c.data_nascimento, c.uf, c.municipio,
                    c.renda_mensal, c.score_bureau,
                ])
            cliente_id = id_por_cpf[c.cpf]
        else:
            cliente_id = p.cliente.cliente_id
        proposta_id = ids["proposta"] + len(propostas)
        propostas.append([
            proposta_id, cliente_id, produto_id[p.modalidade], p.dispositivo_id, p.canal,
            p.valor_solicitado, p.prazo_meses, p.status, p.motivo_recusa, p.criado_em,
            p.decidido_em,
        ])
        if not p.aprovada:
            continue
        contrato_id = ids["contrato"] + len(contratos)
        contratacao = p.decidido_em.date()
        contratos.append([
            contrato_id, proposta_id, cliente_id, produto_id[p.modalidade], p.valor_solicitado,
            p.taxa_juros_mensal, p.prazo_meses, contratacao, p.valor_solicitado, "ativo",
        ])
        for item in price.parcelas(
            p.valor_solicitado, p.taxa_juros_mensal, p.prazo_meses, contratacao
        ):
            parcelas.append([
                ids["parcela"] + len(parcelas), contrato_id, item.numero, item.vencimento,
                item.valor, 0, "aberta",
            ])
    return {
        "cliente": copiar(conn, "core.cliente", [
            "cliente_id", "cpf", "nome", "data_nascimento", "uf", "municipio", "renda_mensal",
            "score_bureau",
        ], clientes),
        "proposta": copiar(conn, "core.proposta", [
            "proposta_id", "cliente_id", "produto_id", "dispositivo_id", "canal",
            "valor_solicitado", "prazo_meses", "status", "motivo_recusa", "criado_em",
            "decidido_em",
        ], propostas),
        "contrato": copiar(conn, "core.contrato", [
            "contrato_id", "proposta_id", "cliente_id", "produto_id", "valor_principal",
            "taxa_juros_mensal", "prazo_meses", "data_contratacao", "saldo_devedor", "status",
        ], contratos),
        "parcela": copiar(conn, "core.parcela", [
            "parcela_id", "contrato_id", "numero", "data_vencimento", "valor_parcela",
            "valor_pago", "status",
        ], parcelas),
    }


def carregar_dia(
    conn: psycopg.Connection, cfg: Mapping[str, Any], dia: date, produto_id: Mapping[str, int]
) -> dict[str, int]:
    """Originação, pagamentos e fechamento de um dia, na transação de quem chama."""
    ids = _proximos_ids(conn)
    plano = Originador(cfg, dia, clientes_elegiveis(conn, dia)).plano_historico()
    linhas = gravar_originacao(conn, plano, ids, produto_id)
    em_aberto = parcelas_em_aberto(conn, dia, cfg["atraso"]["atraso_maximo_dias"])
    pagos = aplicar_pagamentos(conn, pagamentos_do_dia(cfg, dia, em_aberto), ids["pagamento"])
    fechamento = fechar_dia(conn, dia, cfg["atraso"]["dias_baixa_prejuizo"])
    _avancar_sequencias(conn)
    return {
        "cliente": linhas["cliente"],
        "proposta": linhas["proposta"],
        "contrato": linhas["contrato"] + pagos["contrato"] + fechamento["contratos_baixados"],
        "parcela": linhas["parcela"] + pagos["parcela"] + fechamento["parcelas_vencidas"],
        "pagamento": pagos["pagamento"],
        "calendario_operacional": 1,
    }


def contagens(conn: psycopg.Connection) -> tuple[dict[str, int], str]:
    partes = ", ".join(f"(SELECT count(*) FROM core.{t})" for t in TABELAS_CORE)
    numeros = conn.execute(f"SELECT {partes}").fetchone()
    soma = conn.execute("SELECT coalesce(sum(saldo_devedor), 0) FROM core.contrato").fetchone()[0]
    return dict(zip(TABELAS_CORE, numeros, strict=True)), str(soma)


def executar(
    cfg: Mapping[str, Any],
    banco: Banco,
    log: Log | None = None,
    ao_fechar_dia: Callable[[date], None] | None = None,
) -> dict[str, Any]:
    """Carrega (ou retoma) o histórico inteiro; devolve as contagens finais."""
    log = log or Log()
    inicio = time.monotonic()
    data_inicio: date = cfg["historico"]["data_inicio"]
    fim = fim_do_historico(cfg)

    ultimo = banco.executar(lambda conn: conferir_execucao(conn, cfg))
    produto_id = banco.executar(produtos)
    log.info(
        "carga_iniciada",
        semente=cfg["semente"],
        hash_config=hash_config(cfg),
        data_inicio=data_inicio,
        retomando_de=(ultimo + timedelta(days=1)) if ultimo else None,
    )

    def proximo_dia(conn: psycopg.Connection) -> tuple[date, dict[str, int]] | None:
        # Relê o último dia fechado a cada tentativa: uma unidade repetida depois de uma queda
        # nunca carrega o mesmo dia duas vezes.
        ultimo_fechado = ultimo_dia_fechado(conn)
        dia = ultimo_fechado + timedelta(days=1) if ultimo_fechado else data_inicio
        if dia > fim:
            return None
        return dia, carregar_dia(conn, cfg, dia, produto_id)

    while True:
        comeco_dia = time.monotonic()
        resultado = banco.executar(proximo_dia)
        if resultado is None:
            break
        dia, linhas = resultado
        log.info(
            "dia_carregado",
            data_referencia=dia,
            linhas_por_tabela=linhas,
            duracao_ms=int((time.monotonic() - comeco_dia) * 1000),
        )
        if ao_fechar_dia:
            ao_fechar_dia(dia)

    numeros, soma = banco.executar(contagens)
    log.info(
        "carga_concluida",
        contagens=numeros,
        soma_saldo_devedor=soma,
        duracao_s=round(time.monotonic() - inicio, 1),
    )
    return {"contagens": numeros, "soma_saldo_devedor": soma}
