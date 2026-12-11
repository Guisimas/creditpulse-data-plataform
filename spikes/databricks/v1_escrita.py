# Databricks notebook source
# V1: gravação do Databricks no banco `serving` (FR-002, FR-018, FR-019).
# Tenta, nesta ordem, (1) JDBC pelo Spark e (2) psycopg no driver, e para no primeiro que
# funcionar. A linha de teste tem id fixo por método: repetir a gravação não duplica (SC-003).

# COMMAND ----------

# MAGIC %pip install --quiet "psycopg[binary]>=3.2"

# COMMAND ----------

import json
import traceback
import uuid
from datetime import UTC, datetime
from decimal import Decimal

dbutils.widgets.text("metodos", "spark-jdbc,python-psycopg")
METODOS = [m.strip() for m in dbutils.widgets.get("metodos").split(",") if m.strip()]
NAMESPACE = uuid.UUID("6f1c2a4e-0b7d-4c55-9a3e-1d2c3b4a5f60")
VALOR = Decimal("123.45")

HOST = dbutils.secrets.get("spike", "pg_host")
USUARIO = dbutils.secrets.get("spike", "pg_usuario")
SENHA = dbutils.secrets.get("spike", "pg_senha")


def agora():
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def classificar(texto):
    t = texto.lower()
    if any(
        p in t
        for p in (
            "password authentication",
            "permission denied",
            "no pg_hba",
            "not authorized",
            "403",
            "401",
        )
    ):
        return "autorizacao"
    if any(
        p in t
        for p in (
            "timed out",
            "timeout",
            "connection refused",
            "unknownhost",
            "name or service not known",
            "no route",
            "unreachable",
            "could not translate host",
            "connectexception",
        )
    ):
        return "rede"
    if any(
        p in t
        for p in (
            "not supported",
            "unsupported",
            "not available",
            "serverless",
            "quota",
            "not allowed",
        )
    ):
        return "plataforma"
    if any(p in t for p in ("violates", "invalid input", "duplicate key")):
        return "dados"
    return "outro"


def linha(metodo):
    return {
        "id": str(uuid.uuid5(NAMESPACE, metodo)),
        "valor": VALOR,
        "origem": metodo,
        "criado_em": datetime.now(UTC),
    }


def gravar_jdbc(dados):
    from pyspark.sql.types import (
        DecimalType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    url = f"jdbc:postgresql://{HOST}:5432/serving?sslmode=require&stringtype=unspecified"
    opcoes = {"url": url, "user": USUARIO, "password": SENHA, "driver": "org.postgresql.Driver"}
    existente = (
        spark.read.format("jdbc")
        .options(**opcoes)
        .option(
            "query", f"SELECT count(*) AS n FROM spike.teste_escrita WHERE id = '{dados['id']}'"
        )
        .load()
        .collect()[0]["n"]
    )
    if existente:  # mesma semântica do ON CONFLICT (id) DO NOTHING
        return 0
    schema = StructType(
        [
            StructField("id", StringType()),
            StructField("valor", DecimalType(12, 2)),
            StructField("origem", StringType()),
            StructField("criado_em", TimestampType()),
        ]
    )
    df = spark.createDataFrame([dados], schema)
    df.write.format("jdbc").options(**opcoes).option("dbtable", "spike.teste_escrita").mode(
        "append"
    ).save()
    return 1


def gravar_psycopg(dados):
    import psycopg

    with psycopg.connect(
        host=HOST,
        port=5432,
        dbname="serving",
        user=USUARIO,
        password=SENHA,
        sslmode="require",
        connect_timeout=15,
    ) as conexao:
        cursor = conexao.execute(
            "INSERT INTO spike.teste_escrita (id, valor, origem, criado_em) "
            "VALUES (%s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
            (dados["id"], dados["valor"], dados["origem"], dados["criado_em"]),
        )
        return cursor.rowcount


GRAVADORES = {"spark-jdbc": gravar_jdbc, "python-psycopg": gravar_psycopg}

# COMMAND ----------

tentativas = []
for metodo in METODOS:
    inicio = agora()
    dados = linha(metodo)
    try:
        inseridas = GRAVADORES[metodo](dados)
        tentativas.append(
            {
                "metodo": metodo,
                "inicio": inicio,
                "fim": agora(),
                "sucesso": True,
                "metricas": {"linhas_inseridas": inseridas},
            }
        )
        break
    except Exception as erro:
        texto = f"{type(erro).__name__}: {erro}"
        tentativas.append(
            {
                "metodo": metodo,
                "inicio": inicio,
                "fim": agora(),
                "sucesso": False,
                "erro": texto[:1500],
                "classe_erro": classificar(texto + traceback.format_exc()),
            }
        )

resultado = {"tentativas": tentativas}
dbutils.notebook.exit(json.dumps(resultado))
