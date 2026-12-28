"""`terraform plan` no CI: diz o que uma mudança faria no ambiente, sem mostrar nenhum valor.

Uso:
    python -m infra.plano_ci                      # plano de infra/terraform
    python -m infra.plano_ci --conferir-acesso    # a identidade do CI não pode mais do que deve

O log de um repositório público é público. Por isso a saída tem só a ação e o endereço de cada
recurso.
A saída bruta do Terraform nunca é impressa, nem em caso de erro: só o arquivo e a linha.

O plano não consulta a nuvem (`-refresh=false`) nem trava o state (`-lock=false`): a identidade só
lê o state. Os valores que não estão no código (IP, e-mail, webhook, operador) saem do próprio
state. Sem ambiente criado, são fictícios.

Códigos: 0 sucesso, com ou sem mudança; 1 erro no código ou da nuvem (`falha_externa`); 2
pré-condição.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

from infra.operar import CONTAINER_TFSTATE, TF_DIR, Falha, PreCondicao, az, log, rodar

STATE = "fundacao.tfstate"
STATE_BOOTSTRAP = "bootstrap.tfstate"
FICTICIOS = {
    "TF_VAR_ip_local": "203.0.113.10",
    "TF_VAR_email_alerta": "ficticio@example.com",
    "TF_VAR_discord_webhook_alertas": "https://discord.com/api/webhooks/1/ficticio",
    "TF_VAR_operador_object_id": "00000000-0000-0000-0000-000000000000",
}
ACOES = {("create",): "criar", ("update",): "alterar", ("delete",): "apagar",
         ("delete", "create"): "recriar", ("create", "delete"): "recriar"}
EXTERNA = re.compile(
    r"(?i)AADSTS|AuthorizationFailed|AuthorizationPermissionMismatch|authenticat|unauthorized|"
    r"\b(401|403|408|429|5\d\d)\b|timeout|timed out|connection (refused|reset)|no such host|"
    r"TLS handshake|could not (retrieve|query|download)|building (account|AzureRM client)|OIDC|"
    r"(failed to|error) (get|load|retriev\w+|obtain\w*) .*(state|token|blob)")
LOCAL = re.compile(r"\bon ([\w./-]+\.tf(?:test\.hcl)?) line (\d+)")


class FalhaExterna(Falha):
    """A nuvem ou a autenticação falhou: não é um erro do código do PR."""


# ------------------------------------------------------------------ valores do state


def _instancias(state: Mapping[str, Any], tipo: str, nome: str | None = None
                ) -> Iterator[Mapping[str, Any]]:
    for recurso in state.get("resources", []):
        if recurso.get("mode") == "managed" and recurso["type"] == tipo and nome in (
                None, recurso["name"]):
            yield from recurso["instances"]


def _primeiro(state: Mapping[str, Any], tipo: str, nome: str,
              chave: str | None = None) -> Mapping[str, Any]:
    for instancia in _instancias(state, tipo, nome):
        if chave is None or instancia.get("index_key") == chave:
            return instancia["attributes"]
    return {}


def variaveis(state: Mapping[str, Any]) -> dict[str, str]:
    """As variáveis do Terraform como estão no ambiente; fictícias para o que não existir."""
    orcamento = _primeiro(state, "azurerm_consumption_budget_resource_group", "this")
    avisos = orcamento.get("notification") or [{}]
    achadas = {
        "TF_VAR_ip_local": _primeiro(state, "azurerm_postgresql_flexible_server_firewall_rule",
                                     "ip_local").get("start_ip_address"),
        "TF_VAR_email_alerta": next(iter(avisos[0].get("contact_emails") or []), None),
        "TF_VAR_discord_webhook_alertas": _primeiro(
            state, "azurerm_key_vault_secret", "this", "discord-webhook-alertas").get("value"),
        "TF_VAR_operador_object_id": _primeiro(state, "azurerm_role_assignment",
                                               "operador").get("principal_id"),
        "TF_VAR_regiao": _primeiro(state, "azurerm_resource_group", "this").get("location"),
        "TF_VAR_regiao_funcao": _primeiro(
            state, "azurerm_function_app_flex_consumption", "this").get("location"),
        "TF_VAR_orcamento_usd": orcamento.get("amount"),
    }
    assinatura = any(True for _ in _instancias(state, "azurerm_eventgrid_event_subscription"))
    return {**FICTICIOS, **{k: str(v) for k, v in achadas.items() if v},
            "TF_VAR_assinatura_alertas": str(assinatura).lower()}


# ------------------------------------------------------------------ plano


def _so_regrava(r: Mapping[str, Any]) -> bool:
    """Se a única diferença é o `AzureWebJobsStorage` vazio da Function.

    O provider nunca devolve essa configuração na leitura, então todo plano a mostra como nova e o
    `apply` grava de novo o mesmo valor vazio. Qualquer outra diferença junto continua "alterar".
    """
    c = r["change"]
    if r.get("type") != "azurerm_function_app_flex_consumption" or c["actions"] != ["update"]:
        return False
    antes, depois = dict(c["before"]), dict(c["after"])
    config = dict(depois.pop("app_settings", None) or {})
    return (config.pop("AzureWebJobsStorage", None) == ""
            and config == dict(antes.pop("app_settings", None) or {})
            and antes == depois and not _tem_desconhecido(c.get("after_unknown")))


def _tem_desconhecido(valor: Any) -> bool:
    if isinstance(valor, Mapping):
        return any(map(_tem_desconhecido, valor.values()))
    if isinstance(valor, list):
        return any(map(_tem_desconhecido, valor))
    return valor is True


def mudancas(plano: Mapping[str, Any]) -> list[tuple[str, str]]:
    """(ação, endereço) de cada recurso que muda; nada além disso sai daqui."""
    saida = []
    for r in plano.get("resource_changes", []):
        acoes = tuple(r["change"]["actions"])
        if r.get("mode") == "managed" and acoes in ACOES:
            acao = "regravar sem efeito" if _so_regrava(r) else ACOES[acoes]
            saida.append((acao, r["address"]))
    return sorted(saida)


def explicar_erro(texto: str) -> Falha:
    """Um erro sem valores: de quem é a falha e, se for do código, onde está."""
    if EXTERNA.search(texto):
        return FalhaExterna("a nuvem ou a autenticação falhou: não é um erro do código")
    locais = sorted({f"{arquivo}:{linha}" for arquivo, linha in LOCAL.findall(texto)})
    onde = ", ".join(locais) or "local não identificado"
    return Falha(f"o plano falhou em {onde}; rode `terraform plan` localmente para ver o motivo")


def _terraform(*args: str, env: Mapping[str, str] | None = None) -> str:
    r = rodar(["terraform", *args], cwd=TF_DIR, env=env, capturar=True, verificar=False)
    if r.returncode != 0:
        raise explicar_erro(r.stdout + r.stderr)
    return r.stdout


def planejar(assinatura: str, conta: str, terraform: Callable[..., str] = _terraform
             ) -> list[tuple[str, str]]:
    # Sem o resource group: com ele, o backend consultaria a conta no plano de controle.
    terraform("init", "-input=false", "-no-color", "-reconfigure",
              f"-backend-config=storage_account_name={conta}",
              f"-backend-config=container_name={CONTAINER_TFSTATE}")
    state = json.loads(terraform("state", "pull") or "{}")
    env = {**variaveis(state), "TF_VAR_subscription_id": assinatura,
           # O registro automático de provedores grava na assinatura.
           "ARM_RESOURCE_PROVIDER_REGISTRATIONS": "none"}
    with tempfile.TemporaryDirectory() as pasta:
        arquivo = str(Path(pasta) / "plano")
        terraform("plan", "-input=false", "-no-color", "-refresh=false", "-lock=false",
                  f"-out={arquivo}", env=env)
        return mudancas(json.loads(terraform("show", "-json", arquivo)))


# ------------------------------------------------------------------ acesso


class Blobs:
    """O container do state pela API REST, para ver o código exato de cada resposta."""

    def __init__(self, conta: str, token: str) -> None:
        self.base = f"https://{conta}.blob.core.windows.net/{CONTAINER_TFSTATE}"
        self.token = token

    def pedir(self, metodo: str, nome: str = "", corpo: bytes | None = None,
              **consulta: str) -> tuple[int, bytes]:
        url = f"{self.base}/{nome}" if nome else self.base
        if consulta:
            url += "?" + urllib.parse.urlencode(consulta)
        cabecalhos = {"Authorization": f"Bearer {self.token}", "x-ms-version": "2023-11-03"}
        if metodo == "PUT":
            cabecalhos["x-ms-blob-type"] = "BlockBlob"
        pedido = urllib.request.Request(url, data=corpo, method=metodo, headers=cabecalhos)
        try:
            with urllib.request.urlopen(pedido, timeout=30) as resposta:
                return resposta.status, resposta.read()
        except urllib.error.HTTPError as erro:
            return erro.code, b""


def versao_antiga(xml: bytes) -> str | None:
    """O id de uma versão do state do ambiente que não é a atual."""
    for blob in ET.fromstring(xml).iter("Blob"):
        if blob.findtext("Name") == STATE and blob.findtext("IsCurrentVersion") != "true":
            return blob.findtext("VersionId")
    return None


def conferir_acesso(blobs: Blobs) -> dict[str, str]:
    """Três operações que precisam ser recusadas. Só 403 é recusa: 404 ou rede não provam nada."""
    resultado = {}

    def exigir_recusa(nome: str, codigo: int) -> None:
        resultado[nome] = "recusado" if codigo == 403 else f"REPROVADO ({codigo})"

    teste = f"teste-de-acesso-{uuid.uuid4().hex}"
    codigo, _ = blobs.pedir("PUT", teste, b"teste")
    if codigo // 100 == 2:
        blobs.pedir("DELETE", teste)
    exigir_recusa("gravar", codigo)
    exigir_recusa("ler_state_do_bootstrap", blobs.pedir("GET", STATE_BOOTSTRAP)[0])
    codigo, xml = blobs.pedir("GET", restype="container", comp="list", include="versions",
                              prefix=STATE)
    antiga = versao_antiga(xml) if codigo == 200 else None
    if antiga is None:
        resultado["ler_versao_antiga"] = f"REPROVADO (sem versão antiga para testar, {codigo})"
    else:
        exigir_recusa("ler_versao_antiga", blobs.pedir("GET", STATE, versionid=antiga)[0])
    return resultado


# ------------------------------------------------------------------ comando


def _ambiente(*nomes: str) -> list[str]:
    faltando = [n for n in nomes if not os.environ.get(n)]
    if faltando:
        raise PreCondicao(f"faltam as variáveis {', '.join(faltando)}")
    return [os.environ[n] for n in nomes]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m infra.plano_ci")
    parser.add_argument("--conferir-acesso", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.conferir_acesso:
            [conta] = _ambiente("TFSTATE_CONTA")
            token = az("account", "get-access-token", "--resource", "https://storage.azure.com/",
                       "--query", "accessToken", "-o", "tsv")
            resultado = conferir_acesso(Blobs(conta, token))
            for nome, situacao in resultado.items():
                print(f"{nome}: {situacao}")
            return 0 if set(resultado.values()) == {"recusado"} else 1
        assinatura, conta = _ambiente("ARM_SUBSCRIPTION_ID", "TFSTATE_CONTA")
        achadas = planejar(assinatura, conta)
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except FalhaExterna as erro:
        log.erro("falha_externa", str(erro))
        return 1
    except urllib.error.URLError:
        log.erro("falha_externa", "o storage do state não respondeu")
        return 1
    except Falha as erro:
        log.erro("plano_falhou", str(erro))
        return 1
    except Exception as erro:  # noqa: BLE001  (a mensagem poderia trazer um valor do state)
        log.erro("plano_falhou", f"erro inesperado: {type(erro).__name__}")
        return 1
    contagem = Counter(acao for acao, _ in achadas)
    print("Plano: " + (", ".join(f"{n} a {acao}" for acao, n in sorted(contagem.items()))
                       or "nenhuma mudança"))
    for acao, endereco in achadas:
        print(f"  {acao} {endereco}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
