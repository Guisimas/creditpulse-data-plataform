"""Ativa o LOGIN e define as senhas dos papéis de aplicação dos dois bancos.

Uso: `python -m db.papeis` (depois de `python -m db.migrar` nos dois bancos).

`simulador` e `debezium` são criados pelas migrações do `oltp`. No `serving`, `flink_writer` vem
da S002; `api_reader` (API), `powerbi_reader` (relatório) e `alerta_envio` (função de envio dos
alertas) vêm da S003, e são ativados com a conexão do administrador nesse banco. O
`databricks_writer` (S003), escritor do caminho analítico, ganha login na fase 6; o job do
Databricks se conecta com ele só por TLS (`sslmode=require`).

Os papéis são criados sem LOGIN pelas migrações; as senhas vêm do `.env` (copiadas do Key Vault
por `make env`) e nunca ficam em arquivo versionado nem em log. Idempotente.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping

import psycopg
from psycopg import sql

from db.conexao import PreCondicao, dsn_admin, dsn_admin_serving, ler_env
from db.log_json import Log

PAPEIS = {"simulador": "PG_SIMULADOR_SENHA", "debezium": "PG_DEBEZIUM_SENHA"}
PAPEIS_SERVING = {
    "flink_writer": "PG_FLINK_SENHA",
    "api_reader": "PG_API_SENHA",
    "powerbi_reader": "PG_POWERBI_SENHA",
    "alerta_envio": "PG_ALERTA_ENVIO_SENHA",
    "databricks_writer": "PG_DATABRICKS_SENHA",
}

log = Log()


def definir_senhas(dsn: str, senhas: Mapping[str, str]) -> list[str]:
    alterados = []
    with psycopg.connect(dsn, autocommit=True) as conn:
        for papel, senha in senhas.items():
            existe = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (papel,)).fetchone()
            if not existe:
                raise PreCondicao(f"papel {papel} não existe: rode as migrações antes")
            conn.execute(
                sql.SQL("ALTER ROLE {} WITH LOGIN PASSWORD {}").format(
                    sql.Identifier(papel), sql.Literal(senha)
                )
            )
            alterados.append(papel)
            log.info("papel_atualizado", papel=papel, login=True)
    return alterados


def main(argv: list[str] | None = None) -> int:
    valores = ler_env()
    try:
        todas = {**PAPEIS, **PAPEIS_SERVING}
        faltando = [chave for chave in todas.values() if not valores.get(chave)]
        if faltando:
            raise PreCondicao(f"{', '.join(faltando)} ausentes: rode `make env`")
        definir_senhas(dsn_admin(valores), {p: valores[c] for p, c in PAPEIS.items()})
        definir_senhas(
            dsn_admin_serving(valores), {p: valores[c] for p, c in PAPEIS_SERVING.items()}
        )
        return 0
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except psycopg.Error as erro:
        log.erro("papeis_falhou", str(erro).strip().splitlines()[0])
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
