"""Catálogo de casos das regras de integridade do `core` (FR-014, SC-004; data-model.md).

Cada constraint nomeada tem pelo menos um caso inválido (o banco recusa) e o válido equivalente
(o banco aceita). As colunas NOT NULL estão listadas por tabela. O meta-teste em
`test_constraints.py` compara este catálogo com o catálogo do Postgres: constraint ou coluna nova
sem caso aqui faz a suíte falhar.

Os valores podem ser funções do contexto (`Ctx`), para referenciar linhas existentes ou gerar
chaves novas.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal
from itertools import count
from typing import Any

import psycopg
from psycopg import sql

# ---------------------------------------------------------------- utilitários


def gerar_cpf(semente: int) -> str:
    """CPF válido a partir de um número (só para testes do banco)."""
    base = [int(d) for d in f"{semente % 10**9:09d}"]
    if len(set(base)) == 1:
        base[-1] = (base[-1] + 1) % 10
    for tamanho in (9, 10):
        soma = sum(d * (tamanho + 1 - i) for i, d in enumerate(base[:tamanho]))
        base.append((soma * 10 % 11) % 10)
    return "".join(map(str, base))


def anos_atras(dia: date, anos: int) -> date:
    """Mesma regra do `- INTERVAL 'N years'` do Postgres (29/02 vira 28/02)."""
    try:
        return dia.replace(year=dia.year - anos)
    except ValueError:
        return dia.replace(year=dia.year - anos, day=28)


@dataclass
class Ctx:
    """Linhas já existentes e geradores de chaves novas, dentro de uma transação de teste."""

    conn: psycopg.Connection
    hoje: date
    agora: datetime
    cliente_id: int = 0
    cpf: str = ""
    proposta_id: int = 0
    proposta_com_contrato: int = 0
    contrato_id: int = 0
    parcela_id: int = 0
    idempotency_key: uuid.UUID = field(default_factory=uuid.uuid4)
    data_referencia: date = date(2000, 1, 1)
    _seq: count = field(default_factory=lambda: count(1))

    def novo_cpf(self) -> str:
        return gerar_cpf(700_000_000 + next(self._seq))

    def novo_id(self) -> int:
        return 900_000_000 + next(self._seq)

    def proximo_numero(self) -> int:
        return 100 + next(self._seq)

    def nova_data(self) -> date:
        return date(2001, 1, 1) + timedelta(days=next(self._seq))

    def nova_proposta(self) -> int:
        return inserir(self.conn, "proposta", base("proposta", self), "proposta_id")


# ---------------------------------------------------------------- linhas base válidas

TABELAS_IDENTITY = {
    "cliente": "cliente_id",
    "proposta": "proposta_id",
    "contrato": "contrato_id",
    "parcela": "parcela_id",
    "pagamento": "pagamento_id",
}


def base(tabela: str, ctx: Ctx) -> dict[str, Any]:
    if tabela == "cliente":
        return {
            "cpf": ctx.novo_cpf(),
            "nome": "Pessoa Teste",
            "data_nascimento": anos_atras(ctx.hoje, 30),
            "uf": "SP",
            "municipio": "São Paulo",
            "renda_mensal": Decimal("5000.00"),
            "score_bureau": 600,
        }
    if tabela == "produto":
        return {
            "produto_id": 3,
            "modalidade": "cartao",
            "taxa_min_mensal": Decimal("0.0600"),
            "taxa_max_mensal": Decimal("0.1200"),
            "prazo_max_meses": 24,
        }
    if tabela == "proposta":
        return {
            "cliente_id": ctx.cliente_id,
            "produto_id": 1,
            "dispositivo_id": uuid.uuid4(),
            "canal": "app",
            "valor_solicitado": Decimal("1000.00"),
            "prazo_meses": 12,
            "status": "em_analise",
            "motivo_recusa": None,
            "criado_em": ctx.agora,
            "decidido_em": None,
        }
    if tabela == "contrato":
        return {
            "proposta_id": ctx.nova_proposta(),
            "cliente_id": ctx.cliente_id,
            "produto_id": 1,
            "valor_principal": Decimal("1000.00"),
            "taxa_juros_mensal": Decimal("0.0180"),
            "prazo_meses": 12,
            "data_contratacao": ctx.hoje,
            "saldo_devedor": Decimal("1000.00"),
            "status": "ativo",
        }
    if tabela == "parcela":
        return {
            "contrato_id": ctx.contrato_id,
            "numero": ctx.proximo_numero(),
            "data_vencimento": ctx.hoje,
            "valor_parcela": Decimal("100.00"),
            "valor_pago": Decimal("0.00"),
            "status": "aberta",
            "data_pagamento": None,
        }
    if tabela == "pagamento":
        return {
            "parcela_id": ctx.parcela_id,
            "valor": Decimal("100.00"),
            "meio": "pix",
            "idempotency_key": uuid.uuid4(),
            "pago_em": ctx.agora,
        }
    if tabela == "calendario_operacional":
        return {"data_referencia": ctx.nova_data()}
    raise ValueError(tabela)


def inserir(
    conn: psycopg.Connection, tabela: str, linha: dict[str, Any], retorno: str | None = None
) -> Any:
    colunas = list(linha)
    sobrescreve = TABELAS_IDENTITY.get(tabela) in linha
    comando = sql.SQL("INSERT INTO {} ({}) {} VALUES ({}){}").format(
        sql.Identifier("core", tabela),
        sql.SQL(", ").join(map(sql.Identifier, colunas)),
        sql.SQL("OVERRIDING SYSTEM VALUE" if sobrescreve else ""),
        sql.SQL(", ").join(sql.Placeholder() * len(colunas)),
        sql.SQL(" RETURNING {}").format(sql.Identifier(retorno)) if retorno else sql.SQL(""),
    )
    cursor = conn.execute(comando, [linha[c] for c in colunas])
    return cursor.fetchone()[0] if retorno else None


def preparar_ctx(conn: psycopg.Connection) -> Ctx:
    hoje, agora = conn.execute(
        "SELECT (now() AT TIME ZONE 'America/Sao_Paulo')::date, now()"
    ).fetchone()
    ctx = Ctx(conn=conn, hoje=hoje, agora=agora)
    linha = base("cliente", ctx)
    ctx.cpf = linha["cpf"]
    ctx.cliente_id = inserir(conn, "cliente", linha, "cliente_id")
    ctx.proposta_id = ctx.nova_proposta()
    contrato = base("contrato", ctx)
    ctx.proposta_com_contrato = contrato["proposta_id"]
    ctx.contrato_id = inserir(conn, "contrato", contrato, "contrato_id")
    parcela = base("parcela", ctx) | {"numero": 1}
    ctx.parcela_id = inserir(conn, "parcela", parcela, "parcela_id")
    inserir(conn, "pagamento", base("pagamento", ctx) | {"idempotency_key": ctx.idempotency_key})
    inserir(conn, "calendario_operacional", {"data_referencia": ctx.data_referencia})
    # Libera a modalidade `cartao` para os casos de `produto` (nenhuma linha usa o produto 3).
    conn.execute("DELETE FROM core.produto WHERE produto_id = 3")
    return ctx


# ---------------------------------------------------------------- casos

Valores = dict[str, Any] | Callable[[Ctx], dict[str, Any]]


@dataclass(frozen=True)
class Caso:
    regra: str
    tabela: str
    invalido: Valores
    valido: Valores
    descricao: str = ""

    @property
    def id(self) -> str:
        return f"{self.regra}{'-' + self.descricao if self.descricao else ''}"

    def linha(self, ctx: Ctx, qual: str) -> dict[str, Any]:
        valores = self.invalido if qual == "invalido" else self.valido
        extras = valores(ctx) if callable(valores) else valores
        return base(self.tabela, ctx) | extras


def _c(regra: str, tabela: str, invalido: Valores, valido: Valores, descricao: str = "") -> Caso:
    return Caso(regra, tabela, invalido, valido, descricao)


CASOS: list[Caso] = [
    # core.cliente
    _c("pk_cliente", "cliente", lambda c: {"cliente_id": c.cliente_id},
       lambda c: {"cliente_id": c.novo_id()}),
    _c("uq_cliente_cpf", "cliente", lambda c: {"cpf": c.cpf}, {}),
    _c("ck_cliente_cpf_valido", "cliente", {"cpf": "52998224726"}, {"cpf": "52998224725"},
       "digito"),
    _c("ck_cliente_cpf_valido", "cliente", {"cpf": "11111111111"}, {}, "repetido"),
    _c("ck_cliente_idade_18_90", "cliente",
       lambda c: {"data_nascimento": anos_atras(c.hoje, 18) + timedelta(days=1)},
       lambda c: {"data_nascimento": anos_atras(c.hoje, 18)}, "18_anos"),
    _c("ck_cliente_idade_18_90", "cliente",
       lambda c: {"data_nascimento": anos_atras(c.hoje, 91)},
       lambda c: {"data_nascimento": anos_atras(c.hoje, 91) + timedelta(days=1)}, "90_anos"),
    _c("ck_cliente_uf", "cliente", {"uf": "XX"}, {"uf": "AC"}),
    _c("ck_cliente_renda_positiva", "cliente", {"renda_mensal": Decimal("0")},
       {"renda_mensal": Decimal("0.01")}),
    _c("ck_cliente_score_0_1000", "cliente", {"score_bureau": 1001}, {"score_bureau": 1000},
       "maximo"),
    _c("ck_cliente_score_0_1000", "cliente", {"score_bureau": -1}, {"score_bureau": 0},
       "minimo"),
    # core.produto
    _c("pk_produto", "produto", {"produto_id": 1}, {"produto_id": 3}),
    _c("uq_produto_modalidade", "produto", {"modalidade": "pessoal"}, {"modalidade": "cartao"}),
    _c("ck_produto_modalidade", "produto", {"modalidade": "imobiliario"},
       {"modalidade": "cartao"}),
    _c("ck_produto_taxa_min_positiva", "produto", {"taxa_min_mensal": Decimal("0")},
       {"taxa_min_mensal": Decimal("0.0001")}),
    _c("ck_produto_taxa_min_le_max", "produto",
       {"taxa_min_mensal": Decimal("0.1300"), "taxa_max_mensal": Decimal("0.1200")},
       {"taxa_min_mensal": Decimal("0.1200"), "taxa_max_mensal": Decimal("0.1200")}),
    _c("ck_produto_prazo_positivo", "produto", {"prazo_max_meses": 0}, {"prazo_max_meses": 1}),
    # core.proposta
    _c("pk_proposta", "proposta", lambda c: {"proposta_id": c.proposta_id},
       lambda c: {"proposta_id": c.novo_id()}),
    _c("fk_proposta_cliente", "proposta", {"cliente_id": 999_999_999}, {}),
    _c("fk_proposta_produto", "proposta", {"produto_id": 99}, {"produto_id": 2}),
    _c("ck_proposta_canal", "proposta", {"canal": "web"}, {"canal": "correspondente"}),
    _c("ck_proposta_valor_positivo", "proposta", {"valor_solicitado": Decimal("0")},
       {"valor_solicitado": Decimal("0.01")}),
    _c("ck_proposta_prazo_positivo", "proposta", {"prazo_meses": 0}, {"prazo_meses": 1}),
    _c("ck_proposta_status", "proposta", {"status": "pendente"}, {"status": "cancelada"}),
    _c("ck_proposta_motivo_se_recusada", "proposta",
       lambda c: {"status": "recusada", "motivo_recusa": None, "decidido_em": c.agora},
       lambda c: {"status": "recusada", "motivo_recusa": "score baixo", "decidido_em": c.agora}),
    _c("ck_proposta_decidido_ge_criado", "proposta",
       lambda c: {"status": "aprovada", "decidido_em": c.agora - timedelta(seconds=1)},
       lambda c: {"status": "aprovada", "decidido_em": c.agora}, "mesmo_instante"),
    # core.contrato
    _c("pk_contrato", "contrato", lambda c: {"contrato_id": c.contrato_id},
       lambda c: {"contrato_id": c.novo_id()}),
    _c("fk_contrato_proposta", "contrato", {"proposta_id": 999_999_999}, {}),
    _c("uq_contrato_proposta", "contrato", lambda c: {"proposta_id": c.proposta_com_contrato},
       {}),
    _c("fk_contrato_cliente", "contrato", {"cliente_id": 999_999_999}, {}),
    _c("fk_contrato_produto", "contrato", {"produto_id": 99}, {"produto_id": 2}),
    _c("ck_contrato_principal_positivo", "contrato", {"valor_principal": Decimal("0")},
       {"valor_principal": Decimal("0.01")}),
    _c("ck_contrato_prazo_positivo", "contrato", {"prazo_meses": 0}, {"prazo_meses": 1}),
    _c("ck_contrato_saldo_nao_negativo", "contrato", {"saldo_devedor": Decimal("-0.01")},
       {"saldo_devedor": Decimal("0")}),
    _c("ck_contrato_status", "contrato", {"status": "quitado"},
       {"status": "baixado_prejuizo"}),
    # core.parcela
    _c("pk_parcela", "parcela", lambda c: {"parcela_id": c.parcela_id},
       lambda c: {"parcela_id": c.novo_id()}),
    _c("fk_parcela_contrato", "parcela", {"contrato_id": 999_999_999}, {}),
    _c("uq_parcela_contrato_numero", "parcela", {"numero": 1}, {}),
    _c("ck_parcela_numero_positivo", "parcela", {"numero": 0}, {}),
    _c("ck_parcela_valor_positivo", "parcela", {"valor_parcela": Decimal("0")},
       {"valor_parcela": Decimal("0.01"), "valor_pago": Decimal("0")}),
    _c("ck_parcela_valor_pago_nao_negativo", "parcela", {"valor_pago": Decimal("-0.01")},
       {"valor_pago": Decimal("0")}),
    _c("ck_parcela_valor_pago_le_valor", "parcela", {"valor_pago": Decimal("100.01")},
       {"valor_pago": Decimal("100.00")}),
    _c("ck_parcela_status", "parcela", {"status": "atrasada"}, {"status": "vencida"}),
    _c("ck_parcela_data_pagamento_se_paga", "parcela",
       {"status": "paga", "valor_pago": Decimal("100.00"), "data_pagamento": None},
       lambda c: {"status": "paga", "valor_pago": Decimal("100.00"),
                  "data_pagamento": c.hoje}, "paga_no_vencimento"),
    _c("ck_parcela_data_pagamento_se_paga", "parcela",
       {"status": "paga_atraso", "valor_pago": Decimal("100.00"), "data_pagamento": None},
       lambda c: {"status": "paga_atraso", "valor_pago": Decimal("100.00"),
                  "data_pagamento": c.hoje + timedelta(days=5)}, "paga_atraso"),
    # core.pagamento
    _c("pk_pagamento", "pagamento", lambda c: {"pagamento_id": _pagamento_existente(c)},
       lambda c: {"pagamento_id": c.novo_id()}),
    _c("fk_pagamento_parcela", "pagamento", {"parcela_id": 999_999_999}, {}),
    _c("ck_pagamento_valor_positivo", "pagamento", {"valor": Decimal("0")},
       {"valor": Decimal("0.01")}),
    _c("ck_pagamento_meio", "pagamento", {"meio": "cheque"}, {"meio": "debito_folha"}),
    _c("uq_pagamento_idempotency_key", "pagamento",
       lambda c: {"idempotency_key": c.idempotency_key}, {}),
    # core.calendario_operacional
    _c("pk_calendario_operacional", "calendario_operacional",
       lambda c: {"data_referencia": c.data_referencia}, {}),
]


def _pagamento_existente(ctx: Ctx) -> int:
    return ctx.conn.execute(
        "SELECT pagamento_id FROM core.pagamento WHERE idempotency_key = %s",
        (ctx.idempotency_key,),
    ).fetchone()[0]


# Colunas NOT NULL por tabela (sem as chaves IDENTITY, cobertas pelo caso `pk_`).
NAO_NULAS: dict[str, list[str]] = {
    "cliente": ["cpf", "nome", "data_nascimento", "uf", "municipio", "renda_mensal",
                "score_bureau", "criado_em"],
    "produto": ["produto_id", "modalidade", "taxa_min_mensal", "taxa_max_mensal",
                "prazo_max_meses"],
    "proposta": ["cliente_id", "produto_id", "dispositivo_id", "canal", "valor_solicitado",
                 "prazo_meses", "status", "criado_em"],
    "contrato": ["proposta_id", "cliente_id", "produto_id", "valor_principal",
                 "taxa_juros_mensal", "prazo_meses", "data_contratacao", "saldo_devedor",
                 "status"],
    "parcela": ["contrato_id", "numero", "data_vencimento", "valor_parcela", "valor_pago",
                "status"],
    "pagamento": ["parcela_id", "valor", "meio", "idempotency_key", "pago_em"],
    "calendario_operacional": ["data_referencia", "fechado_em"],
}

# Auditoria mantida por trigger (FR-015): um NULL explícito vira a hora do banco, não um erro.
AUDITORIA: dict[str, list[str]] = {
    "cliente": ["atualizado_em"],
    "contrato": ["atualizado_em"],
}
