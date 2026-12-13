"""Montagem dos DSNs a partir do `.env` (sem banco)."""

from __future__ import annotations

import pytest
from psycopg.conninfo import conninfo_to_dict

from db.conexao import PreCondicao, dsn_debezium


def test_dsn_debezium_usa_o_papel_e_tls_fora_da_maquina_local():
    dsn = dsn_debezium({"PG_HOST": "servidor.postgres.database.azure.com",
                        "PG_DEBEZIUM_SENHA": "x"})
    partes = conninfo_to_dict(dsn)
    assert partes["user"] == "debezium"
    assert partes["dbname"] == "oltp"
    assert partes["sslmode"] == "require"


def test_dsn_debezium_sem_senha_e_pre_condicao():
    with pytest.raises(PreCondicao, match="PG_DEBEZIUM_SENHA"):
        dsn_debezium({"PG_HOST": "h"})
