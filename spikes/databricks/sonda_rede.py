# Databricks notebook source
# Sonda de rede da fase 0 (research R1, FR-020).
# Resolve o DNS e abre TCP para o Postgres (5432) e o ADLS (443), separando bloqueio de rede de
# erro de autorização. Os hosts vêm do secret scope `spike` e não são impressos.

# COMMAND ----------

import json
import socket
import time
from datetime import UTC, datetime

dbutils.widgets.text("conta_verificada", "nao")
conta_verificada = dbutils.widgets.get("conta_verificada").strip().lower() == "sim"


def agora():
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def segredo(chave):
    try:
        return dbutils.secrets.get("spike", chave)
    except Exception:
        return None


def sondar(host, porta, timeout=8):
    resultado = {"dns": False, "tcp": False, "erro": None, "ms": None}
    if not host:
        resultado["erro"] = "host ausente no secret scope"
        return resultado
    try:
        enderecos = socket.getaddrinfo(host, porta, proto=socket.IPPROTO_TCP)
        resultado["dns"] = bool(enderecos)
    except OSError as erro:
        resultado["erro"] = f"DNS: {type(erro).__name__}: {erro}"
        return resultado
    inicio = time.monotonic()
    try:
        with socket.create_connection((host, porta), timeout=timeout):
            resultado["tcp"] = True
            resultado["ms"] = round((time.monotonic() - inicio) * 1000)
    except OSError as erro:
        resultado["erro"] = f"TCP: {type(erro).__name__}: {erro}"
    return resultado


# COMMAND ----------

inicio = agora()
conta = segredo("storage_conta")
postgres = sondar(segredo("pg_host"), 5432)
adls = sondar(f"{conta}.dfs.core.windows.net" if conta else None, 443)
resultado = {
    "inicio": inicio,
    "fim": agora(),
    "conta_verificada": conta_verificada,
    "postgres": postgres,
    "adls": adls,
}
print(json.dumps({k: v for k, v in resultado.items()}, indent=2))
dbutils.notebook.exit(json.dumps(resultado))
