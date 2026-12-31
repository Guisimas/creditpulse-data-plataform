"""Tabelas do histórico que o caminho analítico usa: chave, colunas e tipos do estado.

O arquivo Parquet (`historico/cdc/<tabela>/data=AAAA-MM-DD/`) traz as colunas do contrato validado
mais os metadados da captura. O estado guarda só as colunas de negócio que os cálculos usam, mais
`commit_em`, `lsn` e `dia_simulado`, que decidem a versão mais nova de cada chave. CPF, nome e
identificadores de dispositivo nunca entram no estado.
"""

from __future__ import annotations

from dataclasses import dataclass

# Tipos em DDL do Spark.
_ID = "BIGINT"
_DINHEIRO = "DECIMAL(12,2)"


@dataclass(frozen=True)
class Tabela:
    nome: str
    chave: str
    colunas: tuple[tuple[str, str], ...]

    @property
    def nomes(self) -> list[str]:
        return [nome for nome, _ in self.colunas]

    def ddl(self, com_op: bool = False) -> str:
        """Schema do Spark: colunas de negócio e metadados (e `op`, nas linhas lidas do arquivo)."""
        campos = [*self.colunas, *METADADOS, *((("op", "STRING"),) if com_op else ())]
        return ", ".join(f"{nome} {tipo}" for nome, tipo in campos)


METADADOS: tuple[tuple[str, str], ...] = (
    ("commit_em", "TIMESTAMP"),
    ("lsn", "BIGINT"),
    ("dia_simulado", "DATE"),
)

TABELAS: dict[str, Tabela] = {
    t.nome: t
    for t in (
        Tabela("cliente", "cliente_id", (
            ("cliente_id", _ID), ("data_nascimento", "DATE"), ("uf", "STRING"),
            ("municipio", "STRING"), ("renda_mensal", _DINHEIRO), ("score_bureau", "INT"),
            ("criado_em", "TIMESTAMP"), ("atualizado_em", "TIMESTAMP"),
        )),
        Tabela("proposta", "proposta_id", (
            ("proposta_id", _ID), ("cliente_id", _ID), ("produto_id", "INT"),
            ("canal", "STRING"), ("valor_solicitado", _DINHEIRO), ("prazo_meses", "INT"),
            ("status", "STRING"), ("criado_em", "TIMESTAMP"), ("decidido_em", "TIMESTAMP"),
        )),
        Tabela("contrato", "contrato_id", (
            ("contrato_id", _ID), ("proposta_id", _ID), ("cliente_id", _ID),
            ("produto_id", "INT"), ("valor_principal", _DINHEIRO),
            ("taxa_juros_mensal", "DECIMAL(6,4)"), ("prazo_meses", "INT"),
            ("data_contratacao", "DATE"), ("saldo_devedor", _DINHEIRO), ("status", "STRING"),
            ("atualizado_em", "TIMESTAMP"),
        )),
        Tabela("parcela", "parcela_id", (
            ("parcela_id", _ID), ("contrato_id", _ID), ("numero", "INT"),
            ("data_vencimento", "DATE"), ("valor_parcela", _DINHEIRO), ("valor_pago", _DINHEIRO),
            ("status", "STRING"), ("data_pagamento", "DATE"),
        )),
        Tabela("pagamento", "pagamento_id", (
            ("pagamento_id", _ID), ("parcela_id", _ID), ("valor", _DINHEIRO), ("meio", "STRING"),
            ("pago_em", "TIMESTAMP"),
        )),
        Tabela("calendario_operacional", "data_referencia", (
            ("data_referencia", "DATE"), ("fechado_em", "TIMESTAMP"),
        )),
    )
}

# Colunas do arquivo que nunca entram no estado (dados pessoais e identificadores de aparelho).
PROIBIDAS = frozenset({"cpf", "nome", "dispositivo_id", "idempotency_key"})

# Produtos fixos (migração do core): `produto_id → modalidade`.
MODALIDADES = {1: "consignado", 2: "pessoal", 3: "cartao"}

# Região de cada UF, para a feature de região do PD.
REGIOES = {
    "N": ("AC", "AP", "AM", "PA", "RO", "RR", "TO"),
    "NE": ("AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"),
    "CO": ("DF", "GO", "MT", "MS"),
    "SE": ("ES", "MG", "RJ", "SP"),
    "S": ("PR", "RS", "SC"),
}
REGIAO_DA_UF = {uf: regiao for regiao, ufs in REGIOES.items() for uf in ufs}
