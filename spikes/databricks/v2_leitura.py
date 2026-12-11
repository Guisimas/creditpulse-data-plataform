# Databricks notebook source
# V2: leitura do Parquet de teste no ADLS (FR-016, research R2).
# Tenta, nesta ordem, service principal com Spark, service principal com Python no driver, SAS
# de delegação com Spark e SAS com Python; para no primeiro que funcionar. Também testa uma
# credencial inválida, que deve dar erro de autorização e não de rede (história 2, cenário 3).

# COMMAND ----------

# MAGIC %pip install --quiet azure-identity azure-storage-file-datalake

# COMMAND ----------

import io
import json
import re
from datetime import UTC, datetime
from decimal import Decimal

dbutils.widgets.text("metodos", "sp+spark,sp+python,sas+spark,sas+python")
METODOS = [m.strip() for m in dbutils.widgets.get("metodos").split(",") if m.strip()]

CONTA = dbutils.secrets.get("spike", "storage_conta")
CONTAINER = dbutils.secrets.get("spike", "storage_container")
CAMINHO = dbutils.secrets.get("spike", "parquet_caminho")  # cdc/teste/data=AAAA-MM-DD/...
HOST = f"{CONTA}.dfs.core.windows.net"
RAIZ_RELATIVA = CAMINHO.split("/data=")[0]
RAIZ = f"abfss://{CONTAINER}@{HOST}/{RAIZ_RELATIVA}/"
ARQUIVO = f"abfss://{CONTAINER}@{HOST}/{CAMINHO}"
PARTICAO = re.compile(r"data=(\d{4}-\d{2}-\d{2})")


def segredo(chave):
    try:
        return dbutils.secrets.get("spike", chave)
    except Exception:
        return None


def agora():
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def classificar(texto):
    t = texto.lower()
    if any(
        p in t
        for p in (
            "authorizationpermissionmismatch",
            "authenticationfailed",
            "authorizationfailure",
            "aadsts",
            "invalid_client",
            "403",
            "401",
            "this request is not authorized",
            "unauthorized",
        )
    ):
        return "autorizacao"
    if any(
        p in t
        for p in (
            "unknownhost",
            "timed out",
            "timeout",
            "connection refused",
            "name or service not known",
            "unreachable",
            "no route",
            "failed to resolve",
            "connecttimeout",
            "network",
        )
    ):
        return "rede"
    if any(
        p in t
        for p in (
            "config_not_available",
            "not available",
            "not supported",
            "unsupported",
            "serverless",
            "cannot modify the value",
            "quota",
            "not allowed",
        )
    ):
        return "plataforma"
    return "outro"


def configurar_spark(credencial):
    if credencial == "sp":
        spark.conf.set(f"fs.azure.account.auth.type.{HOST}", "OAuth")
        spark.conf.set(
            f"fs.azure.account.oauth.provider.type.{HOST}",
            "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
        )
        spark.conf.set(f"fs.azure.account.oauth2.client.id.{HOST}", segredo("sp_client_id"))
        spark.conf.set(f"fs.azure.account.oauth2.client.secret.{HOST}", segredo("sp_client_secret"))
        spark.conf.set(
            f"fs.azure.account.oauth2.client.endpoint.{HOST}",
            f"https://login.microsoftonline.com/{segredo('sp_tenant_id')}/oauth2/token",
        )
    else:
        spark.conf.set(f"fs.azure.account.auth.type.{HOST}", "SAS")
        spark.conf.set(
            f"fs.azure.sas.token.provider.type.{HOST}",
            "org.apache.hadoop.fs.azurebfs.sas.FixedSASTokenProvider",
        )
        spark.conf.set(f"fs.azure.sas.fixed.token.{HOST}", segredo("sas_token"))


def ler_spark(credencial):
    from pyspark.sql import functions as F

    configurar_spark(credencial)
    particionado = spark.read.parquet(RAIZ)  # partição `data=` vira coluna
    agregado = particionado.agg(F.count("*").alias("n"), F.sum("valor").alias("soma")).collect()[0]
    direto = spark.read.parquet(ARQUIVO).select("id", F.col("data").alias("data_arquivo"))
    conferidas = (
        particionado.select("id", F.col("data").cast("string").alias("data_particao"))
        .join(direto, "id")
        .where(F.col("data_particao") == F.col("data_arquivo").cast("string"))
        .count()
    )
    return {
        "linhas_lidas": agregado["n"],
        "soma_valor": str(agregado["soma"]),
        "linhas_particao_ok": conferidas,
    }


def cliente_python(credencial, invalida=False):
    from azure.identity import ClientSecretCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    if credencial == "sp":
        cred = ClientSecretCredential(
            segredo("sp_tenant_id"),
            segredo("sp_client_id"),
            "segredo-invalido" if invalida else segredo("sp_client_secret"),
        )
    else:
        cred = segredo("sas_token")
    return DataLakeServiceClient(f"https://{HOST}", credential=cred)


def ler_python(credencial):
    import pyarrow.parquet as pq

    sistema = cliente_python(credencial).get_file_system_client(CONTAINER)
    linhas, soma, conferidas = 0, Decimal(0), 0
    for item in sistema.get_paths(path=RAIZ_RELATIVA, recursive=True):
        if item.is_directory or not item.name.endswith(".parquet"):
            continue
        particao = PARTICAO.search(item.name).group(1)
        conteudo = sistema.get_file_client(item.name).download_file().readall()
        for registro in pq.read_table(io.BytesIO(conteudo)).to_pylist():
            linhas += 1
            soma += registro["valor"]
            conferidas += registro["data"].isoformat() == particao
    return {"linhas_lidas": linhas, "soma_valor": str(soma), "linhas_particao_ok": conferidas}


def testar_credencial_invalida():
    try:
        sistema = cliente_python("sp", invalida=True).get_file_system_client(CONTAINER)
        next(iter(sistema.get_paths(path=RAIZ_RELATIVA)), None)
        return "nenhum_erro"
    except Exception as erro:
        return classificar(f"{type(erro).__name__}: {erro}")


# COMMAND ----------

tentativas = []
for metodo in METODOS:
    credencial, forma = metodo.split("+")
    inicio = agora()
    try:
        metricas = ler_spark(credencial) if forma == "spark" else ler_python(credencial)
        tentativas.append(
            {
                "metodo": metodo,
                "inicio": inicio,
                "fim": agora(),
                "sucesso": True,
                "metricas": metricas,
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
                "classe_erro": classificar(texto),
            }
        )

resultado = {"tentativas": tentativas, "credencial_invalida": testar_credencial_invalida()}
dbutils.notebook.exit(json.dumps(resultado))
