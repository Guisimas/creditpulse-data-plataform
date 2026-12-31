"""Operação do ambiente de nuvem.

Uso: `python -m infra.operar bootstrap | up | down | env | funcao`

`funcao` (fase 4) empacota e publica a função de envio dos alertas e cria a assinatura do Event
Grid para ela.

Códigos de saída: 0 sucesso, 1 falha de execução, 2 pré-condição não atendida.
Nenhum valor de segredo é impresso: as senhas vão do cofre direto para o `.env`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import zipfile
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

from infra.log_json import Log

RAIZ = Path(__file__).resolve().parent.parent
BOOTSTRAP_DIR = RAIZ / "infra" / "bootstrap"
TF_DIR = RAIZ / "infra" / "terraform"
LOGS = RAIZ / "infra" / "logs"
ENV = RAIZ / ".env"

RG_TFSTATE = "rg-creditpulse-tfstate"
RG_AMBIENTE = "rg-creditpulse"
CONTAINER_TFSTATE = "tfstate"
PREFIXO_CONTA_TFSTATE = "stcptfstate"
LOCK_TIMEOUT = "-lock-timeout=30m"

# O webhook entra no `up` e no `down`: o Terraform pede todas as variáveis sem padrão nos dois.
OBRIGATORIAS_UP = ("SUBSCRIPTION_ID", "IP_LOCAL", "EMAIL_ALERTA", "DISCORD_WEBHOOK_ALERTAS")

# Chaves que `make env` escreve; todas as outras linhas do .env são do operador e são mantidas.
CHAVES_GERADAS = (
    "PG_HOST",
    "PG_ADMIN_USUARIO",
    "PG_ADMIN_SENHA",
    "PG_SIMULADOR_SENHA",
    "PG_DEBEZIUM_SENHA",
    "PG_FLINK_SENHA",
    "PG_BANCO_OLTP",
    "PG_BANCO_SERVING",
    "KEY_VAULT_URI",
    "ADLS_CONTA",
    "EVENTGRID_TOPICO_ENDPOINT",
    "FUNCTION_APP_NOME",
    "FLINK_SP_CLIENT_ID",
    "FLINK_SP_TENANT_ID",
    "FLINK_SP_CLIENT_SECRET",
    # Fase 4: papéis do consumo, chave da API e identidade do relay no Event Grid.
    "PG_API_SENHA",
    "PG_POWERBI_SENHA",
    "PG_ALERTA_ENVIO_SENHA",
    "API_CHAVE_DEMO",
    "API_CHAVES_SHA256",
    "RELAY_SP_CLIENT_ID",
    "RELAY_SP_TENANT_ID",
    "RELAY_SP_CLIENT_SECRET",
    # Fase 6: escritor do caminho analítico, leitura do data lake e firewall da carga diária.
    "PG_SERVIDOR",
    "PG_DATABRICKS_SENHA",
    "ANALITICO_CLIENTE_ID",
    "ANALITICO_TENANT_ID",
    "ANALITICO_SEGREDO",
    "FIREWALL_CLIENTE_ID",
    "FIREWALL_TENANT_ID",
    "FIREWALL_SEGREDO",
)
SEGREDOS_COFRE = {
    "PG_ADMIN_SENHA": "pg-admin-senha",
    "PG_SIMULADOR_SENHA": "pg-simulador-senha",
    "PG_DEBEZIUM_SENHA": "pg-debezium-senha",
    "PG_FLINK_SENHA": "pg-flink-senha",  # fase 3: papel flink_writer
    "FLINK_SP_CLIENT_SECRET": "flink-sp-segredo",  # fase 3: OAuth do sink Parquet
    "PG_API_SENHA": "pg-api-senha",  # fase 4: papel api_reader
    "PG_POWERBI_SENHA": "pg-powerbi-senha",  # fase 4: papel powerbi_reader
    "PG_ALERTA_ENVIO_SENHA": "pg-alerta-envio-senha",  # fase 4: papel alerta_envio
    "API_CHAVE_DEMO": "api-chave-demo",  # fase 4: chave de demonstração da API
    "RELAY_SP_CLIENT_SECRET": "relay-sp-segredo",  # fase 4: relay no Event Grid
    "PG_DATABRICKS_SENHA": "pg-databricks-senha",  # fase 6: papel databricks_writer
    "ANALITICO_SEGREDO": "analitico-sp-segredo",  # fase 6: leitura do histórico
    "FIREWALL_SEGREDO": "firewall-sp-segredo",  # fase 6: só na VM, abre e fecha a regra
}
# Service principals cujo vencimento da senha o `make env` avisa (saída do Terraform → nome).
VENCIMENTOS = {"flink_sp_vencimento": "flink", "relay_sp_vencimento": "relay",
               "analitico_sp_vencimento": "analitico", "firewall_sp_vencimento": "firewall"}
ASSINATURA_ALERTAS = "module.eventgrid.azurerm_eventgrid_event_subscription.alertas[0]"
AVISO_VENCIMENTO_DIAS = 15
FUNCAO_DIR = RAIZ / "functions" / "alertas"
FUNCOES_ESPERADAS = frozenset({"enviar_alerta", "varrer_envios"})
ESPERA_FUNCOES_S = 300
ERRO_CHAVE_HOST = "Failed to fetch host key"
CABECALHO_GERADO = "# --- Gerado por `make env` (Terraform e Key Vault); não editar ---"

log = Log()


class PreCondicao(Exception):
    """Algo que o operador precisa fazer antes (saída 2)."""


class Falha(Exception):
    """Falha de execução de uma ferramenta (saída 1)."""


# ---------------------------------------------------------------- .env


def ler_env(caminho: Path | None = None) -> dict[str, str]:
    caminho = caminho or ENV
    valores: dict[str, str] = {}
    if not caminho.exists():
        return valores
    for linha in caminho.read_text(encoding="utf-8").splitlines():
        linha = linha.strip()
        if not linha or linha.startswith("#") or "=" not in linha:
            continue
        chave, valor = linha.split("=", 1)
        valores[chave.strip()] = valor.strip()
    return valores


def escrever_env(gerados: Mapping[str, str], caminho: Path | None = None) -> list[str]:
    """Reescreve o .env com as chaves geradas, mantendo as linhas do operador na ordem."""
    caminho = caminho or ENV
    linhas_operador: list[str] = []
    if caminho.exists():
        for linha in caminho.read_text(encoding="utf-8").splitlines():
            if linha.strip() == CABECALHO_GERADO:
                continue
            chave = linha.split("=", 1)[0].strip() if "=" in linha else None
            if chave in CHAVES_GERADAS:
                continue
            linhas_operador.append(linha)
    while linhas_operador and not linhas_operador[-1].strip():
        linhas_operador.pop()
    corpo = [*linhas_operador, "", CABECALHO_GERADO]
    corpo += [f"{chave}={gerados[chave]}" for chave in CHAVES_GERADAS if chave in gerados]
    caminho.write_text("\n".join(corpo) + "\n", encoding="utf-8")
    return [chave for chave in CHAVES_GERADAS if chave in gerados]


def variaveis_terraform(valores: Mapping[str, str]) -> dict[str, str]:
    faltando = [chave for chave in OBRIGATORIAS_UP if not valores.get(chave)]
    if faltando:
        raise PreCondicao(f"preencha no .env: {', '.join(faltando)}")
    variaveis = {
        "TF_VAR_subscription_id": valores["SUBSCRIPTION_ID"],
        "TF_VAR_ip_local": valores["IP_LOCAL"],
        "TF_VAR_email_alerta": valores["EMAIL_ALERTA"],
        # Fase 4: segredo; só no ambiente do processo do Terraform, nunca na linha de comando.
        "TF_VAR_discord_webhook_alertas": valores["DISCORD_WEBHOOK_ALERTAS"],
    }
    opcionais = {
        "REGIAO": "TF_VAR_regiao",
        "REGIAO_FUNCAO": "TF_VAR_regiao_funcao",
        "ORCAMENTO_USD": "TF_VAR_orcamento_usd",
    }
    for chave, variavel in opcionais.items():
        if valores.get(chave):
            variaveis[variavel] = valores[chave]
    return variaveis


# ---------------------------------------------------------------- saída do Terraform


def resumo_apply(texto: str) -> dict[str, int]:
    """Lê `Apply complete! Resources: X added, Y changed, Z destroyed.` (ou `No changes.`)."""
    achado = re.search(r"Resources: (\d+) added, (\d+) changed, (\d+) destroyed", texto)
    if achado:
        adicionados, alterados, removidos = (int(g) for g in achado.groups())
        return {"adicionados": adicionados, "alterados": alterados, "removidos": removidos}
    if "No changes." in texto:
        return {"adicionados": 0, "alterados": 0, "removidos": 0}
    raise Falha("não encontrei o resumo do apply na saída do Terraform")


def resumo_destroy(texto: str) -> int:
    achado = re.search(r"Resources: (\d+) destroyed", texto)
    if achado:
        return int(achado.group(1))
    if "No changes." in texto or "0 to destroy" in texto:
        return 0
    raise Falha("não encontrei o resumo do destroy na saída do Terraform")


# ---------------------------------------------------------------- ferramentas


def _executavel(nome: str) -> str:
    caminho = shutil.which(nome)
    if not caminho:
        raise PreCondicao(f"`{nome}` não está instalado ou não está no PATH")
    return caminho


def rodar(
    comando: list[str],
    *,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    capturar: bool = False,
    verificar: bool = True,
) -> subprocess.CompletedProcess[str]:
    ambiente = {**os.environ, **(env or {})}
    resultado = subprocess.run(
        [_executavel(comando[0]), *comando[1:]],
        cwd=cwd,
        env=ambiente,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=capturar,
        check=False,
    )
    if verificar and resultado.returncode != 0:
        detalhe = (resultado.stderr or "").strip().splitlines()[-1:] if capturar else []
        raise Falha(f"{comando[0]} {comando[1]} terminou com {resultado.returncode} {detalhe}")
    return resultado


def rodar_com_log(
    comando: list[str], *, cwd: Path, env: Mapping[str, str], arquivo: Path
) -> tuple[int, str]:
    """Roda e espelha a saída no terminal e num arquivo de log; devolve (código, texto)."""
    arquivo.parent.mkdir(parents=True, exist_ok=True)
    partes: list[str] = []
    with arquivo.open("w", encoding="utf-8") as destino:
        processo = subprocess.Popen(
            [_executavel(comando[0]), *comando[1:], "-no-color"],
            cwd=cwd,
            env={**os.environ, **env},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        assert processo.stdout is not None
        for linha in processo.stdout:
            sys.stdout.write(linha)
            destino.write(linha)
            partes.append(linha)
        codigo = processo.wait()
    return codigo, "".join(partes)


def az(*args: str) -> str:
    return rodar(["az", *args, "--only-show-errors"], capturar=True).stdout.strip()


def grupo_existe(nome: str, assinatura: str) -> bool:
    return az("group", "exists", "-n", nome, "--subscription", assinatura).lower() == "true"


_GITLEAKS_ACHADO = 3


def varrer_segredos(arquivo: Path) -> None:
    """Roda o gitleaks (Docker) sobre o log; achado = falha."""
    try:
        docker = _executavel("docker")
    except PreCondicao:
        log.aviso("varredura_pulada", "Docker indisponível; rode `make segredos` depois")
        return
    resultado = subprocess.run(
        [
            docker, "run", "--rm", "-v", f"{arquivo.parent}:/logs",
            "ghcr.io/gitleaks/gitleaks:v8.28.0",
            "dir", f"/logs/{arquivo.name}", "--redact", "--no-banner",
            "--exit-code", str(_GITLEAKS_ACHADO),
        ],
        env={**os.environ, "MSYS_NO_PATHCONV": "1"},
        capture_output=True,
        text=True,
        check=False,
    )
    # Código próprio para achado: o 1 também sai do `docker run` com o daemon parado.
    if resultado.returncode == _GITLEAKS_ACHADO:
        raise Falha(f"gitleaks encontrou possível segredo em {arquivo.name}")
    if resultado.returncode != 0:
        log.aviso("varredura_pulada", "gitleaks não rodou; rode `make segredos` depois")
        return
    log.info("varredura_ok", "nenhum segredo no log", arquivo=arquivo.name)


def _momento() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


# ---------------------------------------------------------------- bootstrap


def _conteudo_backend(assinatura: str, conta: str) -> str:
    return (
        f'subscription_id      = "{assinatura}"\n'
        f'resource_group_name  = "{RG_TFSTATE}"\n'
        f'storage_account_name = "{conta}"\n'
        f'container_name       = "{CONTAINER_TFSTATE}"\n'
    )


def _init_remoto(diretorio: Path, *argumentos: str, tentativas: int = 6) -> None:
    """`init` com o backend remoto; repete enquanto o papel de dados recém-criado propaga."""
    for tentativa in range(1, tentativas + 1):
        resultado = rodar(
            ["terraform", "init", "-input=false", "-backend-config=backend.hcl", *argumentos],
            cwd=diretorio,
            capturar=True,
            verificar=False,
        )
        if resultado.returncode == 0:
            return
        if tentativa == tentativas:
            raise Falha(f"terraform init em {diretorio.name} falhou: {resultado.stderr[-400:]}")
        log.aviso("init_repetido", "aguardando permissão no storage", tentativa=tentativa)
        time.sleep(30)


def bootstrap() -> int:
    valores = ler_env()
    assinatura = valores.get("SUBSCRIPTION_ID")
    if not assinatura:
        raise PreCondicao("preencha SUBSCRIPTION_ID no .env")
    env_tf = {"TF_VAR_subscription_id": assinatura}
    if valores.get("REGIAO"):
        env_tf["TF_VAR_regiao"] = valores["REGIAO"]

    if not grupo_existe(RG_TFSTATE, assinatura):
        log.info("bootstrap_criando", "criando o storage do state remoto")
        # Primeira execução: um override troca o backend por `local` só até o storage existir.
        override = BOOTSTRAP_DIR / "backend_override.tf"
        override.write_text('terraform {\n  backend "local" {}\n}\n', encoding="utf-8")
        try:
            rodar(["terraform", "init", "-input=false", "-reconfigure"], cwd=BOOTSTRAP_DIR)
            rodar(
                ["terraform", "apply", "-auto-approve", "-input=false"],
                cwd=BOOTSTRAP_DIR,
                env=env_tf,
            )
            conta = rodar(
                ["terraform", "output", "-raw", "conta"], cwd=BOOTSTRAP_DIR, capturar=True
            ).stdout.strip()
        finally:
            override.unlink(missing_ok=True)
        (BOOTSTRAP_DIR / "backend.hcl").write_text(
            _conteudo_backend(assinatura, conta), encoding="utf-8"
        )
        _init_remoto(BOOTSTRAP_DIR, "-migrate-state", "-force-copy")
        for arquivo in BOOTSTRAP_DIR.glob("terraform.tfstate*"):
            arquivo.unlink()
        log.info("bootstrap_migrado", "state do bootstrap migrado para o storage remoto")
    else:
        contas = az(
            "storage", "account", "list", "-g", RG_TFSTATE, "--subscription", assinatura,
            "--query", f"[?starts_with(name, '{PREFIXO_CONTA_TFSTATE}')].name", "-o", "tsv",
        ).split()
        if len(contas) != 1:
            raise Falha(f"esperava 1 conta do state em {RG_TFSTATE}, achei {len(contas)}")
        conta = contas[0]
        (BOOTSTRAP_DIR / "backend.hcl").write_text(
            _conteudo_backend(assinatura, conta), encoding="utf-8"
        )
        _init_remoto(BOOTSTRAP_DIR, "-reconfigure")
        log.info("bootstrap_encontrado", "storage do state já existe; só conectei a ele")

    (TF_DIR / "backend.hcl").write_text(_conteudo_backend(assinatura, conta), encoding="utf-8")
    log.info("bootstrap_concluido", "backend.hcl gerado", conta=conta, container=CONTAINER_TFSTATE)
    return 0


# ---------------------------------------------------------------- up / down


def _preparar_ambiente() -> dict[str, str]:
    if not (TF_DIR / "backend.hcl").exists():
        raise PreCondicao("rode `make bootstrap` antes (gera infra/terraform/backend.hcl)")
    env_tf = variaveis_terraform(ler_env())
    _init_remoto(TF_DIR, "-reconfigure", tentativas=1)
    liberar_ip_no_cofre(env_tf)
    return env_tf


def liberar_ip_no_cofre(env_tf: Mapping[str, str], espera_s: float = 30) -> bool:
    """Garante que o `IP_LOCAL` atual alcança o cofre antes do `apply`/`destroy`.

    O refresh do Terraform lê os segredos pelo plano de dados do Key Vault, que o firewall do
    cofre bloqueia para um IP novo: sem isto, uma troca de IP trancaria o operador para fora. A
    regra é incluída pelo plano de controle (que o firewall não filtra); o `apply` seguinte deixa
    a lista de IPs exatamente igual a `ip_local`. Devolve True se precisou incluir.
    """
    nome = rodar(
        ["terraform", "output", "-raw", "key_vault_nome"],
        cwd=TF_DIR, capturar=True, verificar=False,
    )
    if nome.returncode != 0 or not nome.stdout.strip():
        return False  # ambiente ainda não criado
    cofre, ip = nome.stdout.strip(), env_tf["TF_VAR_ip_local"]
    assinatura = env_tf["TF_VAR_subscription_id"]
    regras = az(
        "keyvault", "network-rule", "list", "--name", cofre, "--subscription", assinatura,
        "--query", "ipRules[].value", "-o", "tsv",
    ).split()
    if ip in regras or f"{ip}/32" in regras:
        return False
    az(
        "keyvault", "network-rule", "add", "--name", cofre, "--subscription", assinatura,
        "--ip-address", f"{ip}/32",
    )
    log.info("cofre_ip_liberado", "IP_LOCAL novo incluído no firewall do cofre", cofre=cofre)
    time.sleep(espera_s)  # propagação da regra
    return True


def assinatura_criada() -> bool:
    """A assinatura dos alertas já existe no state (criada pelo `make funcao-publicar`)?"""
    resultado = rodar(["terraform", "state", "list"], cwd=TF_DIR, capturar=True, verificar=False)
    return resultado.returncode == 0 and ASSINATURA_ALERTAS in resultado.stdout.split()


# Segredos que `make infra-up TROCAR=...` gera de novo (troca de um segredo vazado). O valor novo
# vai ao cofre; `make env` o traz ao `.env`, e `make migrate` o aplica ao papel no banco.
TROCAVEIS = {
    "api_chave_demo": "random_password.api_chave_demo",
    "api": 'random_password.banco["api"]',
    "powerbi": 'random_password.banco["powerbi"]',
    "alerta_envio": 'random_password.banco["alerta_envio"]',
}


def alvos_troca(nomes: str | None) -> list[str]:
    """`-replace=` de cada segredo pedido (separados por vírgula); nome desconhecido é erro."""
    pedidos = [n.strip() for n in (nomes or "").split(",") if n.strip()]
    desconhecidos = sorted(set(pedidos) - set(TROCAVEIS))
    if desconhecidos:
        raise PreCondicao(f"TROCAR aceita {', '.join(sorted(TROCAVEIS))}; recebeu "
                          f"{', '.join(desconhecidos)}")
    return [f"-replace={TROCAVEIS[n]}" for n in dict.fromkeys(pedidos)]


def up(trocar: str | None = None) -> int:
    substituir = alvos_troca(trocar)
    env_tf = _preparar_ambiente()
    # Um `infra-up` depois da publicação da função não pode apagar a assinatura dos alertas.
    if assinatura_criada():
        env_tf = {**env_tf, "TF_VAR_assinatura_alertas": "true"}
    if substituir:
        log.info("troca_de_segredos", segredos=[n.strip() for n in trocar.split(",") if n.strip()])
    return aplicar(env_tf, substituir)


def aplicar(env_tf: Mapping[str, str], substituir: Sequence[str] = ()) -> int:
    arquivo = LOGS / f"apply-{_momento()}.log"
    inicio = time.monotonic()
    codigo, texto = rodar_com_log(
        ["terraform", "apply", "-auto-approve", "-input=false", LOCK_TIMEOUT, *substituir],
        cwd=TF_DIR,
        env=env_tf,
        arquivo=arquivo,
    )
    duracao = round(time.monotonic() - inicio, 1)
    varrer_segredos(arquivo)
    if codigo != 0:
        log.erro(
            "apply_falhou",
            "rode `make infra-up` de novo para completar, ou `make infra-down`",
            log_arquivo=arquivo.name,
            duracao_s=duracao,
        )
        return 1
    log.info("apply_concluido", **resumo_apply(texto), duracao_s=duracao, log_arquivo=arquivo.name)
    return 0


def fechar_regras_da_carga() -> None:
    """Apaga as regras amplas da carga diária que tenham sobrado. O destroy remove o servidor de
    qualquer jeito: sem credencial do firewall, só avisa."""
    try:
        from analitico.orquestrar import fechar_sobra, montar_firewall
        from analitico.segredos import ler_env

        fechar_sobra(montar_firewall(ler_env()))
    except Exception as erro:
        log.aviso("firewall_sobra_nao_conferida", f"{type(erro).__name__}: {erro}"[:300])


def down() -> int:
    fechar_regras_da_carga()
    env_tf = _preparar_ambiente()
    arquivo = LOGS / f"destroy-{_momento()}.log"
    inicio = time.monotonic()
    codigo, texto = rodar_com_log(
        ["terraform", "destroy", "-auto-approve", "-input=false", LOCK_TIMEOUT],
        cwd=TF_DIR,
        env=env_tf,
        arquivo=arquivo,
    )
    duracao = round(time.monotonic() - inicio, 1)
    if codigo != 0:
        log.erro("destroy_falhou", log_arquivo=arquivo.name, duracao_s=duracao)
        return 1
    assinatura = env_tf["TF_VAR_subscription_id"]
    restantes = 0
    if grupo_existe(RG_AMBIENTE, assinatura):
        restantes = len(
            json.loads(az("resource", "list", "-g", RG_AMBIENTE, "--subscription", assinatura))
        )
    log.info(
        "destroy_concluido",
        removidos=resumo_destroy(texto),
        recursos_restantes=restantes,
        duracao_s=duracao,
        log_arquivo=arquivo.name,
    )
    return 0 if restantes == 0 else 1


# ---------------------------------------------------------------- env


def saidas_terraform() -> dict[str, str]:
    bruto = rodar(["terraform", "output", "-json"], cwd=TF_DIR, capturar=True).stdout
    return {nome: item.get("value") for nome, item in json.loads(bruto or "{}").items()}


def ler_segredo(uri_cofre: str, nome: str) -> str:
    import truststore
    from azure.identity import DefaultAzureCredential
    from azure.keyvault.secrets import SecretClient

    # Usa o repositório de certificados do sistema operacional: funciona também em redes com
    # inspeção de TLS (proxy corporativo, antivírus), cuja CA o sistema já confia.
    truststore.inject_into_ssl()

    credencial = DefaultAzureCredential(exclude_interactive_browser_credential=True)
    return SecretClient(vault_url=uri_cofre, credential=credencial).get_secret(nome).value or ""


def avisar_vencimento(
    saidas: Mapping[str, str], agora: datetime | None = None, saida: str = "flink_sp_vencimento"
) -> int | None:
    """Dias até o vencimento da senha de um service principal; avisa a 15 dias ou menos."""
    vencimento = saidas.get(saida)
    if not vencimento:
        return None
    nome = VENCIMENTOS[saida]
    fim = datetime.fromisoformat(vencimento.replace("Z", "+00:00"))
    dias = (fim - (agora or datetime.now(UTC))).days
    if dias <= AVISO_VENCIMENTO_DIAS:
        log.aviso(f"segredo_{nome}_vencendo",
                  f"a senha do service principal do {nome} vence em {dias} dias: "
                  "rode `make infra-up` para gerar outra", dias=dias)
    return dias


def sha256_chave(chave: str) -> str:
    """A API guarda só o SHA-256 da chave (hex), nunca a chave."""
    return hashlib.sha256(chave.encode("utf-8")).hexdigest()


def montar_env(saidas: Mapping[str, str], segredo) -> dict[str, str]:
    if not saidas.get("key_vault_uri"):
        raise PreCondicao("o ambiente não foi criado: rode `make infra-up` antes")
    gerados = {
        "PG_HOST": saidas["pg_host"],
        "PG_ADMIN_USUARIO": saidas["pg_admin_usuario"],
        "PG_BANCO_OLTP": "oltp",
        "PG_BANCO_SERVING": "serving",
        "KEY_VAULT_URI": saidas["key_vault_uri"],
        "ADLS_CONTA": saidas["adls_conta"],
        "EVENTGRID_TOPICO_ENDPOINT": saidas["eventgrid_topico_endpoint"],
        "FUNCTION_APP_NOME": saidas["function_app_nome"],
        # Fase 3: identidade do Flink no data lake.
        "FLINK_SP_CLIENT_ID": saidas["flink_sp_client_id"],
        "FLINK_SP_TENANT_ID": saidas["flink_sp_tenant_id"],
        # Fase 4: identidade do relay dos alertas no Event Grid.
        "RELAY_SP_CLIENT_ID": saidas["relay_sp_client_id"],
        "RELAY_SP_TENANT_ID": saidas["relay_sp_tenant_id"],
        # Fase 6: caminho analítico. O tenant é o mesmo das outras identidades.
        "PG_SERVIDOR": saidas["pg_servidor"],
        "ANALITICO_CLIENTE_ID": saidas["analitico_sp_client_id"],
        "ANALITICO_TENANT_ID": saidas["flink_sp_tenant_id"],
        "FIREWALL_CLIENTE_ID": saidas["firewall_sp_client_id"],
        "FIREWALL_TENANT_ID": saidas["flink_sp_tenant_id"],
    }
    for chave, nome in SEGREDOS_COFRE.items():
        gerados[chave] = segredo(saidas["key_vault_uri"], nome)
    gerados["API_CHAVES_SHA256"] = sha256_chave(gerados["API_CHAVE_DEMO"])
    for saida in VENCIMENTOS:
        avisar_vencimento(saidas, saida=saida)
    return gerados


def env() -> int:
    if not (TF_DIR / "backend.hcl").exists():
        raise PreCondicao("rode `make bootstrap` antes (gera infra/terraform/backend.hcl)")
    _init_remoto(TF_DIR, "-reconfigure", tentativas=1)
    escritas = escrever_env(montar_env(saidas_terraform(), ler_segredo))
    log.info("env_escrito", ".env atualizado", chaves=escritas)
    return 0


# ---------------------------------------------------------------- funcao


def _arquivos_funcao(origem: Path = FUNCAO_DIR) -> list[Path]:
    """Código da função: módulos, `host.json`, `requirements.txt` e os certificados."""
    arquivos = [*sorted(origem.glob("*.py")), origem / "host.json", origem / "requirements.txt",
                *sorted((origem / "certificados").glob("*.pem"))]
    faltando = [a.name for a in arquivos if not a.exists()]
    if faltando or not (origem / "function_app.py").exists():
        raise PreCondicao(f"pacote da função incompleto: {faltando or ['function_app.py']}")
    return arquivos


def empacotar_funcao(destino: Path, origem: Path = FUNCAO_DIR) -> Path:
    """Zip com o código e as dependências já instaladas para Linux (sem build remoto)."""
    with tempfile.TemporaryDirectory(prefix="funcao-") as temporario:
        pasta = Path(temporario)
        for arquivo in _arquivos_funcao(origem):
            alvo = pasta / arquivo.relative_to(origem)
            alvo.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(arquivo, alvo)
        pacotes = pasta / ".python_packages" / "lib" / "site-packages"
        rodar(["uv", "pip", "install", "--quiet", "--target", str(pacotes),
               "--python-platform", "x86_64-manylinux2014", "--python-version", "3.12",
               "--only-binary", ":all:", "-r", str(pasta / "requirements.txt")])
        destino.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(destino, "w", zipfile.ZIP_DEFLATED) as pacote:
            for arquivo in sorted(pasta.rglob("*")):
                if arquivo.is_file() and "__pycache__" not in arquivo.parts:
                    pacote.write(arquivo, arquivo.relative_to(pasta).as_posix())
    return destino


def funcoes_publicadas(nome_app: str, assinatura: str) -> set[str]:
    bruto = az("functionapp", "function", "list", "-g", RG_AMBIENTE, "-n", nome_app,
               "--subscription", assinatura, "--query", "[].name", "-o", "json")
    return {nome.split("/")[-1] for nome in json.loads(bruto or "[]")}


def esperar_funcoes(nome_app: str, assinatura: str, espera_s: float = ESPERA_FUNCOES_S,
                    dormir: Callable[[float], None] = time.sleep) -> bool:
    inicio = time.monotonic()
    while True:
        presentes = funcoes_publicadas(nome_app, assinatura)
        if FUNCOES_ESPERADAS <= presentes:
            return True
        if time.monotonic() - inicio >= espera_s:
            log.erro("funcoes_ausentes", "a publicação não registrou as duas funções",
                     esperadas=sorted(FUNCOES_ESPERADAS), presentes=sorted(presentes))
            return False
        log.info("aguardando_funcoes", presentes=sorted(presentes))
        dormir(10)


def funcao() -> int:
    """Empacota, publica a função e cria a assinatura do Event Grid para ela."""
    env_tf = _preparar_ambiente()
    saidas = saidas_terraform()
    nome_app = saidas.get("function_app_nome")
    if not nome_app:
        raise PreCondicao("ambiente sem a Function App: rode `make infra-up` antes")
    assinatura = env_tf["TF_VAR_subscription_id"]
    pacote = empacotar_funcao(LOGS / f"funcao-{_momento()}.zip")
    log.info("funcao_empacotada", pacote=pacote.name, bytes=pacote.stat().st_size)
    inicio = time.monotonic()
    try:
        az("functionapp", "deployment", "source", "config-zip", "-g", RG_AMBIENTE, "-n", nome_app,
           "--subscription", assinatura, "--src", str(pacote))
    except Falha as erro:
        # No Flex Consumption, o `az` pode falhar na consulta do estado depois do envio do pacote
        # ("Failed to fetch host key"). Quem decide é a espera pelas funções publicadas.
        if ERRO_CHAVE_HOST not in str(erro):
            raise
        log.aviso("estado_da_publicacao_indisponivel", "o pacote foi enviado; esperando as funções")
    if not esperar_funcoes(nome_app, assinatura, ESPERA_FUNCOES_S):
        return 1
    log.info("funcao_publicada", function_app=nome_app,
             duracao_s=round(time.monotonic() - inicio, 1))
    return aplicar({**env_tf, "TF_VAR_assinatura_alertas": "true"})


# ---------------------------------------------------------------- CLI

COMANDOS = {"bootstrap": bootstrap, "up": up, "down": down, "env": env, "funcao": funcao}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m infra.operar")
    parser.add_argument("comando", choices=sorted(COMANDOS))
    parser.add_argument("--trocar", help="só no `up`: segredos a gerar de novo, por vírgula")
    args = parser.parse_args(argv)
    try:
        if args.trocar is not None:
            if args.comando != "up":
                raise PreCondicao("--trocar só vale no `up`")
            return up(args.trocar)
        return COMANDOS[args.comando]()
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except Falha as erro:
        log.erro("falha", str(erro))
        return 1


if __name__ == "__main__":
    sys.exit(main())
