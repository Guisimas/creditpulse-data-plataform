"""O plano do CI: nenhum valor na saída, erros classificados e acesso só de leitura."""

from __future__ import annotations

import json
import urllib.error

import pytest

from infra import plano_ci
from infra.operar import Falha

SENSIVEIS = {
    "ip": "198.51.100.77",
    "email": "responsavel@exemplo.com.br",
    "webhook": "https://discord.com/api/webhooks/987654321/token-real_do-canal",
    "senha": "S3nha-do-banco_XYZ",
    "operador": "aaaaaaaa-1111-2222-3333-444444444444",
    "assinatura": "bbbbbbbb-1111-2222-3333-444444444444",
}


def _recurso(tipo, nome, atributos, chave=None, modo="managed"):
    instancia = {"attributes": atributos}
    if chave:
        instancia["index_key"] = chave
    return {"mode": modo, "type": tipo, "name": nome, "instances": [instancia]}


STATE = {"resources": [
    _recurso("azurerm_postgresql_flexible_server_firewall_rule", "servicos_azure",
             {"start_ip_address": "0.0.0.0"}),
    _recurso("azurerm_postgresql_flexible_server_firewall_rule", "ip_local",
             {"start_ip_address": SENSIVEIS["ip"]}),
    _recurso("azurerm_consumption_budget_resource_group", "this",
             {"amount": 5, "notification": [{"contact_emails": [SENSIVEIS["email"]]}]}),
    _recurso("azurerm_key_vault_secret", "this", {"value": SENSIVEIS["senha"]}, "pg-admin-senha"),
    _recurso("azurerm_key_vault_secret", "this", {"value": SENSIVEIS["webhook"]},
             "discord-webhook-alertas"),
    _recurso("azurerm_role_assignment", "operador", {"principal_id": SENSIVEIS["operador"]}),
    _recurso("azurerm_resource_group", "this", {"location": "brazilsouth"}),
]}
PLANO = {"variables": {"email_alerta": {"value": SENSIVEIS["email"]}}, "resource_changes": [
    {"mode": "managed", "address": "module.postgres.azurerm_postgresql_flexible_server.this",
     "change": {"actions": ["update"], "before": {"senha": SENSIVEIS["senha"]},
                "after": {"id": f"/subscriptions/{SENSIVEIS['assinatura']}"}}},
    {"mode": "managed", "address": "random_string.sufixo",
     "change": {"actions": ["delete", "create"], "after": {"x": SENSIVEIS["ip"]}}},
    {"mode": "managed", "address": "azurerm_resource_group.this",
     "change": {"actions": ["no-op"], "after": {}}},
    {"mode": "data", "address": "data.azurerm_client_config.atual",
     "change": {"actions": ["read"], "after": {"object_id": SENSIVEIS["operador"]}}},
]}


@pytest.fixture
def ambiente(monkeypatch):
    monkeypatch.setenv("ARM_SUBSCRIPTION_ID", SENSIVEIS["assinatura"])
    monkeypatch.setenv("TFSTATE_CONTA", "stcptfstateabc")


class Resultado:
    def __init__(self, returncode=0, stdout="", stderr=""):
        self.returncode, self.stdout, self.stderr = returncode, stdout, stderr


def _terraform_falso(monkeypatch, state=STATE, falha_em=None, erro=""):
    chamadas = []

    def rodar(comando, *, cwd, env, capturar, verificar):
        assert capturar and not verificar, "a saída bruta nunca vai direto para o log"
        chamadas.append((comando[1:], dict(env or {})))
        if comando[1] == falha_em:
            return Resultado(1, stderr=erro)
        return Resultado(stdout={"state": json.dumps(state),
                                 "show": json.dumps(PLANO)}.get(comando[1], SENSIVEIS["senha"]))

    monkeypatch.setattr(plano_ci, "rodar", rodar)
    return chamadas


def _sem_vazamento(capsys) -> str:
    saida = "".join(capsys.readouterr())
    for nome, valor in SENSIVEIS.items():
        assert valor not in saida, nome
    return saida


def test_plano_mostra_so_acao_e_endereco(ambiente, monkeypatch, capsys):
    _terraform_falso(monkeypatch)
    assert plano_ci.main([]) == 0, "mudança pendente não é erro"
    assert _sem_vazamento(capsys).splitlines() == [
        "Plano: 1 a alterar, 1 a recriar",
        "  alterar module.postgres.azurerm_postgresql_flexible_server.this",
        "  recriar random_string.sufixo"]


def _funcao(antes: dict, depois: dict, **change) -> list[tuple[str, str]]:
    return plano_ci.mudancas({"resource_changes": [{
        "mode": "managed", "type": "azurerm_function_app_flex_consumption", "address": "f",
        "change": {"actions": ["update"], "before": antes, "after": depois, **change}}]})


def test_so_a_configuracao_que_o_provider_nao_le_conta_como_sem_efeito():
    antes = {"nome": "f", "app_settings": {"A": "1"}}
    vazia = {"A": "1", "AzureWebJobsStorage": ""}
    assert _funcao(antes, {"nome": "f", "app_settings": vazia},
                   after_unknown={"identity": [{}]}) == [("regravar sem efeito", "f")]
    for depois, extra in (({"nome": "g", "app_settings": vazia}, {}),
                          ({"nome": "f", "app_settings": {**vazia, "A": "2"}}, {}),
                          ({"nome": "f", "app_settings": {**vazia, "AzureWebJobsStorage": "x"}}, {}),
                          ({"nome": "f", "app_settings": vazia}, {"after_unknown": {"id": True}})):
        assert _funcao(antes, depois, **extra) == [("alterar", "f")]


def test_plano_usa_os_valores_do_state_sem_refresh_nem_trava(ambiente, monkeypatch):
    chamadas = _terraform_falso(monkeypatch)
    plano_ci.main([])
    [(comando, env)] = [c for c in chamadas if c[0][0] == "plan"]
    assert {"-refresh=false", "-lock=false"} <= set(comando)
    assert not any(v in " ".join(comando) for v in SENSIVEIS.values())
    assert env["TF_VAR_ip_local"] == SENSIVEIS["ip"]
    assert env["TF_VAR_email_alerta"] == SENSIVEIS["email"]
    assert env["TF_VAR_discord_webhook_alertas"] == SENSIVEIS["webhook"]
    assert env["TF_VAR_operador_object_id"] == SENSIVEIS["operador"]
    assert env["TF_VAR_assinatura_alertas"] == "false"
    assert env["ARM_RESOURCE_PROVIDER_REGISTRATIONS"] == "none"
    assert not {c[0] for c, _ in chamadas} & {"apply", "destroy", "import"}


def test_sem_ambiente_os_valores_sao_ficticios():
    v = plano_ci.variaveis({"resources": []})
    assert {k: v[k] for k in plano_ci.FICTICIOS} == plano_ci.FICTICIOS
    assert "TF_VAR_regiao" not in v


@pytest.mark.parametrize(("erro", "evento", "trecho"), [
    (f'Error: Invalid value "{SENSIVEIS["senha"]}"\n  on modules/postgres/main.tf line 91, in x:',
     "plano_falhou", "modules/postgres/main.tf:91"),
    (f"Error: AADSTS700213: No matching record for {SENSIVEIS['assinatura']}", "falha_externa",
     "autenticação"),
    (f"Error: Failed to get existing workspaces: 403 {SENSIVEIS['ip']}", "falha_externa", "nuvem"),
    ("Error: dial tcp: lookup x: no such host", "falha_externa", "nuvem"),
])
def test_erro_sai_classificado_e_sem_a_saida_bruta(ambiente, monkeypatch, capsys, erro, evento,
                                                  trecho):
    _terraform_falso(monkeypatch, falha_em="plan", erro=erro)
    assert plano_ci.main([]) == 1
    saida = _sem_vazamento(capsys)
    assert evento in saida and trecho in saida


def test_erro_inesperado_nao_mostra_a_mensagem(ambiente, monkeypatch, capsys):
    def quebra(*_):
        raise ValueError(SENSIVEIS["senha"])

    monkeypatch.setattr(plano_ci, "planejar", quebra)
    assert plano_ci.main([]) == 1
    assert "ValueError" in _sem_vazamento(capsys)


def test_sem_variaveis_e_pre_condicao(monkeypatch):
    monkeypatch.delenv("TFSTATE_CONTA", raising=False)
    assert plano_ci.main([]) == 2


# ------------------------------------------------------------------ acesso

VERSOES = b"""<EnumerationResults><Blobs>
<Blob><Name>fundacao.tfstate</Name><VersionId>v2</VersionId>
<IsCurrentVersion>true</IsCurrentVersion></Blob>
<Blob><Name>fundacao.tfstate</Name><VersionId>v1</VersionId></Blob>
</Blobs></EnumerationResults>"""


class Blobs:
    def __init__(self, gravar=403, bootstrap=403, antiga=403, versoes=VERSOES):
        self.codigos = {"PUT": gravar, "bootstrap": bootstrap, "antiga": antiga}
        self.versoes, self.pedidos = versoes, []

    def pedir(self, metodo, nome="", corpo=None, **consulta):
        self.pedidos.append((metodo, nome))
        if metodo in ("PUT", "DELETE"):
            return self.codigos["PUT"], b""
        if consulta.get("comp") == "list":
            return 200, self.versoes
        if consulta.get("versionid"):
            assert consulta["versionid"] == "v1"
            return self.codigos["antiga"], b""
        return self.codigos["bootstrap"], b""


def test_as_tres_operacoes_recusadas_aprovam():
    blobs = Blobs()
    assert set(plano_ci.conferir_acesso(blobs).values()) == {"recusado"}
    gravados = [n for m, n in blobs.pedidos if m == "PUT"]
    assert gravados and not any(n.endswith(".tfstate") for n in gravados)
    assert not [p for p in blobs.pedidos if p[0] == "DELETE"]


@pytest.mark.parametrize("codigo", [200, 404, 500])
@pytest.mark.parametrize("operacao", ["gravar", "bootstrap", "antiga"])
def test_so_403_vale_como_recusa(operacao, codigo):
    r = plano_ci.conferir_acesso(Blobs(**{operacao: codigo}))
    assert sum(v != "recusado" for v in r.values()) == 1


def test_se_a_gravacao_passar_o_blob_de_teste_e_apagado():
    blobs = Blobs(gravar=201)
    plano_ci.conferir_acesso(blobs)
    [gravado] = [n for m, n in blobs.pedidos if m == "PUT"]
    assert ("DELETE", gravado) in blobs.pedidos


def test_sem_versao_antiga_nao_ha_prova():
    r = plano_ci.conferir_acesso(Blobs(versoes=b"<EnumerationResults/>"))
    assert r["ler_versao_antiga"].startswith("REPROVADO")


def test_falha_de_rede_reprova(ambiente, monkeypatch, capsys):
    monkeypatch.setattr(plano_ci, "az", lambda *a: SENSIVEIS["senha"])

    def sem_rede(*a, **k):
        raise urllib.error.URLError("rede")

    monkeypatch.setattr(plano_ci.Blobs, "pedir", sem_rede)
    assert plano_ci.main(["--conferir-acesso"]) == 1
    assert "falha_externa" in _sem_vazamento(capsys)


def test_a_mensagem_de_erro_do_codigo_nao_e_externa():
    assert not isinstance(plano_ci.explicar_erro("Error: Unsupported argument\n on main.tf line 3"),
                          plano_ci.FalhaExterna)
    assert isinstance(plano_ci.explicar_erro("x"), Falha)
