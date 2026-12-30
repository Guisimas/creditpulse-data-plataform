"""Testes da operação do ambiente, sem nuvem: Terraform, `az` e Key Vault são simulados."""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import pytest

from infra import operar

SAIDAS = {
    "pg_host": "psql-creditpulse-abc123.postgres.database.azure.com",
    "pg_admin_usuario": "cpadmin",
    "key_vault_uri": "https://kv-creditpulse-abc123.vault.azure.net/",
    "adls_conta": "stcpdlabc123",
    "eventgrid_topico_endpoint": "https://evgt.example/api/events",
    "function_app_nome": "func-creditpulse-abc123",
    "resource_group": "rg-creditpulse",
    "key_vault_nome": "kv-creditpulse-abc123",
    "flink_sp_client_id": "11111111-2222-3333-4444-555555555555",
    "flink_sp_tenant_id": "00000000-0000-0000-0000-000000000001",
    "flink_sp_vencimento": "2099-01-01T00:00:00Z",
    "relay_sp_client_id": "22222222-2222-3333-4444-555555555555",
    "relay_sp_tenant_id": "00000000-0000-0000-0000-000000000001",
    "relay_sp_vencimento": "2099-01-01T00:00:00Z",
    "pg_servidor": "psql-creditpulse-abc123",
    "analitico_sp_client_id": "33333333-2222-3333-4444-555555555555",
    "analitico_sp_vencimento": "2099-01-01T00:00:00Z",
    "firewall_sp_client_id": "44444444-2222-3333-4444-555555555555",
    "firewall_sp_vencimento": "2099-01-01T00:00:00Z",
}
SEGREDOS = {
    "pg-admin-senha": "Adm1n-segredo_XYZ",
    "pg-simulador-senha": "S1mul-segredo_XYZ",
    "pg-debezium-senha": "Deb3z-segredo_XYZ",
    "pg-flink-senha": "Fl1nk-segredo_XYZ",
    "flink-sp-segredo": "Sp-segredo~XYZ",
    "pg-api-senha": "segredo-segredo",
    "pg-powerbi-senha": "Pb1-segredo_XYZ",
    "pg-alerta-envio-senha": "Al3rt-segredo_XYZ",
    "api-chave-demo": "chave-demo-de-teste_XYZ",
    "relay-sp-segredo": "Relay-segredo~XYZ",
    "pg-databricks-senha": "Dbx-segredo_XYZ",
    "analitico-sp-segredo": "Analitico-segredo~XYZ",
    "firewall-sp-segredo": "Firewall-segredo~XYZ",
}
WEBHOOK = "https://discord.com/api/webhooks/123456789/token-de-teste_abc"


def _segredo(_uri: str, nome: str) -> str:
    return SEGREDOS[nome]


# ---------------------------------------------------------------- variáveis do Terraform


def test_variaveis_terraform_obrigatorias_e_opcionais():
    variaveis = operar.variaveis_terraform(
        {
            "SUBSCRIPTION_ID": "sub",
            "IP_LOCAL": "203.0.113.10",
            "EMAIL_ALERTA": "a@example.com",
            "DISCORD_WEBHOOK_ALERTAS": WEBHOOK,
            "REGIAO": "eastus2",
            "ORCAMENTO_USD": "5",
        }
    )
    assert variaveis == {
        "TF_VAR_subscription_id": "sub",
        "TF_VAR_ip_local": "203.0.113.10",
        "TF_VAR_email_alerta": "a@example.com",
        "TF_VAR_discord_webhook_alertas": WEBHOOK,
        "TF_VAR_regiao": "eastus2",
        "TF_VAR_orcamento_usd": "5",
    }


@pytest.mark.parametrize("faltando", operar.OBRIGATORIAS_UP)
def test_variavel_obrigatoria_faltando_e_pre_condicao(faltando):
    valores = {"SUBSCRIPTION_ID": "sub", "IP_LOCAL": "203.0.113.10", "EMAIL_ALERTA": "a@b.com",
               "DISCORD_WEBHOOK_ALERTAS": WEBHOOK}
    valores[faltando] = ""
    with pytest.raises(operar.PreCondicao, match=faltando):
        operar.variaveis_terraform(valores)


def test_up_sem_bootstrap_sai_com_codigo_2(monkeypatch, tmp_path):
    monkeypatch.setattr(operar, "TF_DIR", tmp_path)
    assert operar.main(["up"]) == 2


# ---------------------------------------------------------------- resumo do Terraform


def test_resumo_apply_com_alteracoes():
    texto = "...\nApply complete! Resources: 31 added, 0 changed, 0 destroyed.\n"
    assert operar.resumo_apply(texto) == {"adicionados": 31, "alterados": 0, "removidos": 0}


def test_resumo_apply_sem_mudancas():
    texto = "No changes. Your infrastructure matches the configuration.\n"
    assert operar.resumo_apply(texto) == {"adicionados": 0, "alterados": 0, "removidos": 0}


def test_resumo_apply_ilegivel_e_falha():
    with pytest.raises(operar.Falha):
        operar.resumo_apply("Error: algo deu errado")


def test_resumo_destroy():
    assert operar.resumo_destroy("Destroy complete! Resources: 31 destroyed.") == 31


# ---------------------------------------------------------------- .env


def test_env_preserva_operador_e_grava_gerados(tmp_path: Path):
    arquivo = tmp_path / ".env"
    arquivo.write_text(
        "# meu comentário\nIP_LOCAL=203.0.113.10\nEMAIL_ALERTA=a@example.com\n"
        "PG_HOST=antigo.example\n",
        encoding="utf-8",
    )
    escritas = operar.escrever_env(operar.montar_env(SAIDAS, _segredo), arquivo)

    texto = arquivo.read_text(encoding="utf-8")
    valores = operar.ler_env(arquivo)
    assert "# meu comentário" in texto
    assert valores["IP_LOCAL"] == "203.0.113.10"
    assert valores["EMAIL_ALERTA"] == "a@example.com"
    assert valores["PG_HOST"] == SAIDAS["pg_host"]
    assert valores["PG_SIMULADOR_SENHA"] == SEGREDOS["pg-simulador-senha"]
    assert valores["PG_BANCO_OLTP"] == "oltp"
    assert valores["PG_FLINK_SENHA"] == SEGREDOS["pg-flink-senha"]  # fase 3
    assert valores["FLINK_SP_CLIENT_ID"] == SAIDAS["flink_sp_client_id"]  # fase 3
    assert valores["FLINK_SP_TENANT_ID"] == SAIDAS["flink_sp_tenant_id"]
    assert valores["FLINK_SP_CLIENT_SECRET"] == SEGREDOS["flink-sp-segredo"]
    assert texto.count("PG_HOST=") == 1
    assert set(escritas) == set(operar.CHAVES_GERADAS)
    # Fase 4: papéis do consumo, chave da API (e o SHA-256 dela) e identidade do relay.
    assert valores["PG_API_SENHA"] == SEGREDOS["pg-api-senha"]
    assert valores["PG_POWERBI_SENHA"] == SEGREDOS["pg-powerbi-senha"]
    assert valores["PG_ALERTA_ENVIO_SENHA"] == SEGREDOS["pg-alerta-envio-senha"]
    assert valores["API_CHAVE_DEMO"] == SEGREDOS["api-chave-demo"]
    assert valores["API_CHAVES_SHA256"] == hashlib.sha256(
        SEGREDOS["api-chave-demo"].encode()).hexdigest()
    assert valores["RELAY_SP_CLIENT_ID"] == SAIDAS["relay_sp_client_id"]
    assert valores["RELAY_SP_TENANT_ID"] == SAIDAS["relay_sp_tenant_id"]
    assert valores["RELAY_SP_CLIENT_SECRET"] == SEGREDOS["relay-sp-segredo"]
    # Fase 6: escritor do analítico, leitura do data lake e firewall da carga.
    assert valores["PG_SERVIDOR"] == SAIDAS["pg_servidor"]
    assert valores["PG_DATABRICKS_SENHA"] == SEGREDOS["pg-databricks-senha"]
    assert valores["ANALITICO_CLIENTE_ID"] == SAIDAS["analitico_sp_client_id"]
    assert valores["ANALITICO_TENANT_ID"] == SAIDAS["flink_sp_tenant_id"]
    assert valores["ANALITICO_SEGREDO"] == SEGREDOS["analitico-sp-segredo"]
    assert valores["FIREWALL_CLIENTE_ID"] == SAIDAS["firewall_sp_client_id"]
    assert valores["FIREWALL_TENANT_ID"] == SAIDAS["flink_sp_tenant_id"]
    assert valores["FIREWALL_SEGREDO"] == SEGREDOS["firewall-sp-segredo"]


def test_env_reescrito_duas_vezes_fica_igual(tmp_path: Path):
    arquivo = tmp_path / ".env"
    arquivo.write_text("IP_LOCAL=203.0.113.10\n", encoding="utf-8")
    operar.escrever_env(operar.montar_env(SAIDAS, _segredo), arquivo)
    primeiro = arquivo.read_text(encoding="utf-8")
    operar.escrever_env(operar.montar_env(SAIDAS, _segredo), arquivo)
    assert arquivo.read_text(encoding="utf-8") == primeiro


def test_aviso_a_15_dias_do_vencimento_do_segredo_do_flink(capsys):
    from datetime import UTC, datetime

    agora = datetime(2026, 12, 1, tzinfo=UTC)
    longe = {**SAIDAS, "flink_sp_vencimento": "2027-01-30T00:00:00Z"}
    assert operar.avisar_vencimento(longe, agora) == 60
    assert "segredo_flink_vencendo" not in capsys.readouterr().err
    perto = {**SAIDAS, "flink_sp_vencimento": "2026-12-11T00:00:00Z"}
    assert operar.avisar_vencimento(perto, agora) == 10
    erro = capsys.readouterr().err
    assert "segredo_flink_vencendo" in erro
    assert SEGREDOS["flink-sp-segredo"] not in erro


def test_env_sem_ambiente_criado_e_pre_condicao():
    with pytest.raises(operar.PreCondicao):
        operar.montar_env({}, _segredo)


def test_comando_env_nao_imprime_segredos(monkeypatch, tmp_path, capsys):
    (tmp_path / "backend.hcl").write_text("", encoding="utf-8")
    monkeypatch.setattr(operar, "TF_DIR", tmp_path)
    monkeypatch.setattr(operar, "ENV", tmp_path / ".env")
    monkeypatch.setattr(operar, "_init_remoto", lambda *a, **k: None)
    monkeypatch.setattr(operar, "saidas_terraform", lambda: SAIDAS)
    monkeypatch.setattr(operar, "ler_segredo", _segredo)

    assert operar.main(["env"]) == 0

    saida = capsys.readouterr()
    for valor in SEGREDOS.values():
        assert valor not in saida.out
        assert valor not in saida.err
    linha = json.loads(saida.err.strip().splitlines()[-1])
    assert linha["evento"] == "env_escrito"


# ---------------------------------------------------------------- saídas do Terraform


def test_nenhuma_saida_do_terraform_expoe_segredo():
    """Senhas só no cofre; as saídas trazem nomes e endereços."""
    texto = (operar.TF_DIR / "outputs.tf").read_text(encoding="utf-8")
    nomes = re.findall(r'output\s+"([^"]+)"', texto)
    assert nomes, "nenhuma saída encontrada"
    for nome in nomes:
        assert not any(p in nome for p in ("senha", "password", "secret", "chave")), nome
    assert "sensitive" not in texto
    assert "random_password" not in texto


# ---------------------------------------------------------------- IP novo no cofre


class _Resultado:
    def __init__(self, codigo: int, saida: str) -> None:
        self.returncode, self.stdout = codigo, saida


def _env_tf(ip="203.0.113.7"):
    return {"TF_VAR_ip_local": ip, "TF_VAR_subscription_id": "00000000-0000-0000-0000-000000000000"}


def test_ip_novo_e_incluido_no_cofre_antes_do_apply(monkeypatch):
    chamadas = []
    monkeypatch.setattr(operar, "rodar", lambda *a, **k: _Resultado(0, "kv-teste"))
    monkeypatch.setattr(
        operar, "az", lambda *a: chamadas.append(a) or ("198.51.100.1/32" if "list" in a else "")
    )
    assert operar.liberar_ip_no_cofre(_env_tf(), espera_s=0) is True
    assert any("add" in c and "203.0.113.7/32" in c for c in chamadas)


def test_ip_ja_liberado_nao_mexe_no_cofre(monkeypatch):
    chamadas = []
    monkeypatch.setattr(operar, "rodar", lambda *a, **k: _Resultado(0, "kv-teste"))
    monkeypatch.setattr(operar, "az", lambda *a: chamadas.append(a) or "203.0.113.7/32")
    assert operar.liberar_ip_no_cofre(_env_tf(), espera_s=0) is False
    assert not any("add" in c for c in chamadas)


def test_sem_ambiente_criado_nao_consulta_o_cofre(monkeypatch):
    monkeypatch.setattr(operar, "rodar", lambda *a, **k: _Resultado(1, ""))
    monkeypatch.setattr(operar, "az", lambda *a: pytest.fail("não deveria chamar o az"))
    assert operar.liberar_ip_no_cofre(_env_tf(), espera_s=0) is False


# ---------------------------------------------------------------- fase 4


def test_env_preserva_o_webhook_do_operador(tmp_path: Path):
    arquivo = tmp_path / ".env"
    arquivo.write_text(f"# Fase 4\nDISCORD_WEBHOOK_ALERTAS={WEBHOOK}\nIP_LOCAL=203.0.113.10\n",
                       encoding="utf-8")
    operar.escrever_env(operar.montar_env(SAIDAS, _segredo), arquivo)
    valores = operar.ler_env(arquivo)
    assert valores["DISCORD_WEBHOOK_ALERTAS"] == WEBHOOK
    assert valores["IP_LOCAL"] == "203.0.113.10"
    assert "DISCORD_WEBHOOK_ALERTAS" not in operar.CHAVES_GERADAS


def test_aviso_de_vencimento_do_segredo_do_relay(capsys):
    from datetime import UTC, datetime

    agora = datetime(2026, 12, 1, tzinfo=UTC)
    perto = {**SAIDAS, "relay_sp_vencimento": "2026-12-05T00:00:00Z"}
    assert operar.avisar_vencimento(perto, agora, saida="relay_sp_vencimento") == 4
    erro = capsys.readouterr().err
    assert "segredo_relay_vencendo" in erro
    assert SEGREDOS["relay-sp-segredo"] not in erro


class _Captura:
    def __init__(self) -> None:
        self.env: dict[str, str] = {}
        self.comandos: list[list[str]] = []


def _up_simulado(monkeypatch, tmp_path, capsys, estado: str) -> _Captura:
    captura = _Captura()
    monkeypatch.setattr(operar, "ENV", tmp_path / ".env")
    (tmp_path / ".env").write_text(
        "SUBSCRIPTION_ID=sub\nIP_LOCAL=203.0.113.10\nEMAIL_ALERTA=a@example.com\n"
        f"DISCORD_WEBHOOK_ALERTAS={WEBHOOK}\n", encoding="utf-8")
    monkeypatch.setattr(operar, "TF_DIR", tmp_path)
    monkeypatch.setattr(operar, "LOGS", tmp_path / "logs")
    (tmp_path / "backend.hcl").write_text("", encoding="utf-8")
    monkeypatch.setattr(operar, "_init_remoto", lambda *a, **k: None)
    monkeypatch.setattr(operar, "liberar_ip_no_cofre", lambda *a, **k: False)
    monkeypatch.setattr(operar, "varrer_segredos", lambda *a: None)
    def _rodar(comando, **_):
        captura.comandos.append(comando)
        return _Resultado(0, estado)

    monkeypatch.setattr(operar, "rodar", _rodar)

    def _apply(comando, *, cwd, env, arquivo):
        captura.comandos.append(comando)
        captura.env = dict(env)
        return 0, "Apply complete! Resources: 1 added, 0 changed, 0 destroyed."

    monkeypatch.setattr(operar, "rodar_com_log", _apply)
    assert operar.main(["up"]) == 0
    saida = capsys.readouterr()
    assert WEBHOOK not in saida.out + saida.err
    return captura


def test_up_passa_o_webhook_so_pelo_ambiente_e_sem_assinatura(monkeypatch, tmp_path, capsys):
    captura = _up_simulado(monkeypatch, tmp_path, capsys, estado="module.postgres.x\n")
    assert captura.env["TF_VAR_discord_webhook_alertas"] == WEBHOOK
    assert "TF_VAR_assinatura_alertas" not in captura.env
    for comando in captura.comandos:
        assert WEBHOOK not in " ".join(comando)


def test_up_preserva_a_assinatura_ja_criada(monkeypatch, tmp_path, capsys):
    captura = _up_simulado(monkeypatch, tmp_path, capsys,
                           estado=f"module.postgres.x\n{operar.ASSINATURA_ALERTAS}\n")
    assert captura.env["TF_VAR_assinatura_alertas"] == "true"


def test_up_sem_webhook_e_pre_condicao(monkeypatch, tmp_path):
    monkeypatch.setattr(operar, "ENV", tmp_path / ".env")
    (tmp_path / ".env").write_text(
        "SUBSCRIPTION_ID=sub\nIP_LOCAL=203.0.113.10\nEMAIL_ALERTA=a@example.com\n"
        "DISCORD_WEBHOOK_ALERTAS=\n", encoding="utf-8")
    monkeypatch.setattr(operar, "TF_DIR", tmp_path)
    (tmp_path / "backend.hcl").write_text("", encoding="utf-8")
    assert operar.main(["up"]) == 2


def test_trocar_gera_de_novo_so_os_segredos_pedidos(monkeypatch, tmp_path, capsys):
    captura = _Captura()
    monkeypatch.setattr(operar, "_preparar_ambiente", lambda: {"TF_VAR_x": "1"})
    monkeypatch.setattr(operar, "assinatura_criada", lambda: True)
    monkeypatch.setattr(operar, "LOGS", tmp_path)
    monkeypatch.setattr(operar, "varrer_segredos", lambda *a: None)

    def _apply(comando, *, cwd, env, arquivo):
        captura.comandos.append(comando)
        captura.env = dict(env)
        return 0, "Apply complete! Resources: 1 added, 0 changed, 1 destroyed."

    monkeypatch.setattr(operar, "rodar_com_log", _apply)
    assert operar.main(["up", "--trocar", "api_chave_demo, api,api"]) == 0
    (comando,) = captura.comandos
    assert comando[-2:] == ["-replace=random_password.api_chave_demo",
                            '-replace=random_password.banco["api"]']
    assert captura.env["TF_VAR_assinatura_alertas"] == "true"
    assert "troca_de_segredos" in capsys.readouterr().err


def test_trocar_recusa_segredo_desconhecido_e_fora_do_up(monkeypatch):
    monkeypatch.setattr(operar, "rodar_com_log", lambda *a, **k: pytest.fail("não aplica"))
    assert operar.main(["up", "--trocar", "admin"]) == 2
    assert operar.main(["env", "--trocar", "api"]) == 2
    assert operar.alvos_troca(None) == []


def test_down_fecha_as_regras_da_carga_antes_do_destroy(monkeypatch):
    ordem = []
    monkeypatch.setattr("analitico.segredos.ler_env", lambda: {"FIREWALL_SEGREDO": "x"})
    monkeypatch.setattr("analitico.orquestrar.montar_firewall", lambda env: "firewall")
    monkeypatch.setattr("analitico.orquestrar.fechar_sobra",
                        lambda fw: ordem.append(("fechar", fw)))

    def preparar():
        ordem.append(("destroy",))
        raise operar.PreCondicao("parar aqui")

    monkeypatch.setattr(operar, "_preparar_ambiente", preparar)
    with pytest.raises(operar.PreCondicao):
        operar.down()
    assert ordem == [("fechar", "firewall"), ("destroy",)]


def test_down_sem_credencial_do_firewall_so_avisa(monkeypatch, capsys):
    from analitico import orquestrar

    def sem_credencial(env):
        raise orquestrar.PreCondicao("credencial do firewall ausente")

    monkeypatch.setattr("analitico.segredos.ler_env", lambda: {})
    monkeypatch.setattr("analitico.orquestrar.montar_firewall", sem_credencial)
    operar.fechar_regras_da_carga()
    assert "firewall_sobra_nao_conferida" in capsys.readouterr().err


def test_vm_validacao_fecha_as_regras_da_carga_ao_apagar():
    script = (Path(operar.__file__).parent / "validacao_vm.sh").read_text(encoding="utf-8")
    corpo = script.split("apagar() {", 1)[1].split("}", 1)[0]
    assert corpo.strip().splitlines()[0].strip() == "fechar_regras_da_carga"
    assert "analitico.orquestrar fechar-sobra" in script
