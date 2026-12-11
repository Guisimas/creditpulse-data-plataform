"""Acesso ao banco do simulador: conexão, COPY, UPDATE em lote e reconexão (research R14; FR-026).

Toda escrita roda dentro de `Banco.executar(unidade)`: a unidade abre uma transação, lê o estado
de que precisa e grava. Se a conexão cair, a transação é desfeita, o simulador reconecta com
espera exponencial (1 a 30 s) e roda a unidade de novo, que relê o estado: nada se perde nem se
duplica.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable, Sequence
from typing import Any, TypeVar

import psycopg
from psycopg import sql

from simulator.log_json import Log

T = TypeVar("T")


class Banco:
    def __init__(
        self,
        dsn: str,
        log: Log | None = None,
        espera_inicial_s: float = 1.0,
        espera_max_s: float = 30.0,
        tentativas_max: int = 12,
    ) -> None:
        self.dsn = dsn
        self.log = log or Log()
        self.espera_inicial_s = espera_inicial_s
        self.espera_max_s = espera_max_s
        self.tentativas_max = tentativas_max
        self._conn: psycopg.Connection | None = None
        self._ja_conectou = False

    def _conectar(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self.dsn, autocommit=True)
            self._ja_conectou = True
        return self._conn

    def fechar(self) -> None:
        if self._conn is not None and not self._conn.closed:
            self._conn.close()
        self._conn = None

    def executar(self, unidade: Callable[[psycopg.Connection], T], **contexto: Any) -> T:
        """Roda `unidade(conn)` numa transação, repetindo a unidade inteira se a conexão cair."""
        tentativa = 0
        while True:
            try:
                conn = self._conectar()
                with conn.transaction():
                    resultado = unidade(conn)
                if tentativa:
                    self.log.info("conexao_retomada", tentativa=tentativa, **contexto)
                return resultado
            except psycopg.OperationalError as erro:
                tentativa += 1
                self.fechar()
                # Sem nenhuma conexão bem-sucedida, o erro é de configuração (host, senha, TLS):
                # falha logo em vez de insistir. Depois da primeira, é queda: reconecta.
                if not self._ja_conectou or tentativa > self.tentativas_max:
                    raise
                espera = min(self.espera_max_s, self.espera_inicial_s * 2 ** (tentativa - 1))
                self.log.aviso(
                    "conexao_perdida",
                    str(erro).strip().splitlines()[0] if str(erro).strip() else "",
                    tentativa=tentativa,
                    espera_s=espera,
                    **contexto,
                )
                time.sleep(espera)


def copiar(
    conn: psycopg.Connection, tabela: str, colunas: Sequence[str], linhas: Iterable[Sequence]
) -> int:
    """COPY em `core.<tabela>`; devolve o número de linhas."""
    comando = sql.SQL("COPY {} ({}) FROM STDIN").format(
        sql.Identifier(*tabela.split(".")), sql.SQL(", ").join(map(sql.Identifier, colunas))
    )
    total = 0
    with conn.cursor() as cur, cur.copy(comando) as copy:
        for linha in linhas:
            copy.write_row(linha)
            total += 1
    return total


def atualizar_de(
    conn: psycopg.Connection,
    tabela: str,
    chave: str,
    colunas: dict[str, str],
    linhas: Sequence[Sequence],
    atribuicoes: str | None = None,
) -> int:
    """`UPDATE tabela … FROM` uma tabela temporária carregada por COPY.

    `colunas` mapeia nome → tipo SQL; a primeira é a `chave`. `atribuicoes` permite expressões
    (o padrão é `coluna = t.coluna` para cada coluna que não é a chave).
    """
    if not linhas:
        return 0
    temporaria = f"tmp_{tabela.split('.')[-1]}_{chave}"
    definicao = ", ".join(f"{nome} {tipo}" for nome, tipo in colunas.items())
    conn.execute(f"CREATE TEMP TABLE {temporaria} ({definicao}) ON COMMIT DROP")
    copiar(conn, temporaria, list(colunas), linhas)
    atribuicoes = atribuicoes or ", ".join(f"{c} = t.{c}" for c in colunas if c != chave)
    cur = conn.execute(
        f"UPDATE {tabela} AS alvo SET {atribuicoes} FROM {temporaria} AS t "
        f"WHERE alvo.{chave} = t.{chave}"
    )
    conn.execute(f"DROP TABLE {temporaria}")
    return cur.rowcount
