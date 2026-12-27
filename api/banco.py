"""Pool assíncrono de conexões com o `serving` (papel `api_reader`)."""

from __future__ import annotations

from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from api.log_json import Log

log = Log()


class BancoIndisponivel(Exception):
    """O `serving` não respondeu: a API devolve 503."""


class Banco:
    def __init__(self, dsn: str, minimo: int = 2, maximo: int = 10, espera_s: float = 2.0) -> None:
        self.pool = AsyncConnectionPool(
            dsn, min_size=minimo, max_size=maximo, open=False, timeout=espera_s,
            kwargs={"row_factory": dict_row, "autocommit": True},
        )
        self.disponivel = False

    async def abrir(self) -> None:
        # Sem esperar: a API sobe mesmo com o banco fora e responde 503 até ele voltar.
        await self.pool.open(wait=False)

    async def fechar(self) -> None:
        await self.pool.close()

    async def todos(self, consulta: str, parametros: Any = None) -> list[dict[str, Any]]:
        try:
            async with self.pool.connection() as conn:
                cur = await conn.execute(consulta, parametros)
                linhas = await cur.fetchall()
        except (psycopg.OperationalError, PoolTimeout) as erro:
            self._marcar(False, erro)
            raise BancoIndisponivel(type(erro).__name__) from erro
        self._marcar(True)
        return linhas

    async def um(self, consulta: str, parametros: Any = None) -> dict[str, Any] | None:
        linhas = await self.todos(consulta, parametros)
        return linhas[0] if linhas else None

    async def verificar(self) -> bool:
        try:
            await self.todos("SELECT 1 AS ok")
        except BancoIndisponivel:
            return False
        return True

    def _marcar(self, disponivel: bool, erro: BaseException | None = None) -> None:
        if disponivel != self.disponivel:
            if disponivel:
                log.info("banco_disponivel")
            else:
                log.erro("banco_indisponivel", type(erro).__name__ if erro else "")
        self.disponivel = disponivel
