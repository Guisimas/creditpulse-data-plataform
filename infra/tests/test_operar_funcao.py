"""Subcomando `funcao`: pacote, publicação, espera pelas funções e assinatura do Event Grid."""

from __future__ import annotations

import json
import zipfile
from pathlib import Path

import pytest

from infra import operar


def _origem(tmp_path: Path) -> Path:
    origem = tmp_path / "alertas"
    (origem / "certificados").mkdir(parents=True)
    (origem / "__pycache__").mkdir()
    for nome in ("function_app.py", "envio.py", "mensagem.py"):
        (origem / nome).write_text("# código\n")
    (origem / "host.json").write_text("{}")
    (origem / "requirements.txt").write_text("httpx==0.29.0\n")
    (origem / "certificados" / "raiz.pem").write_text("pem\n")
    (origem / "__pycache__" / "x.pyc").write_bytes(b"\0")
    return origem


def test_pacote_tem_codigo_dependencias_linux_e_nada_de_cache(tmp_path, monkeypatch):
    comandos: list[list[str]] = []

    def rodar(comando, **_):
        comandos.append(comando)
        alvo = Path(comando[comando.index("--target") + 1])
        (alvo / "httpx").mkdir(parents=True)
        (alvo / "httpx" / "__init__.py").write_text("")

    monkeypatch.setattr(operar, "rodar", rodar)
    pacote = operar.empacotar_funcao(tmp_path / "saida" / "f.zip", _origem(tmp_path))
    (comando,) = comandos
    assert comando[:3] == ["uv", "pip", "install"]
    assert comando[comando.index("--python-platform") + 1] == "x86_64-manylinux2014"
    assert comando[comando.index("--python-version") + 1] == "3.12"
    assert comando[comando.index("--only-binary") + 1] == ":all:"
    nomes = set(zipfile.ZipFile(pacote).namelist())
    assert {"function_app.py", "envio.py", "mensagem.py", "host.json", "requirements.txt",
            "certificados/raiz.pem", ".python_packages/lib/site-packages/httpx/__init__.py"} \
        <= nomes
    assert not [n for n in nomes if "__pycache__" in n or n.endswith(".pyc")]


def test_pacote_incompleto_e_pre_condicao(tmp_path):
    origem = _origem(tmp_path)
    (origem / "host.json").unlink()
    with pytest.raises(operar.PreCondicao, match="host.json"):
        operar.empacotar_funcao(tmp_path / "f.zip", origem)


def test_o_pacote_real_tem_os_arquivos_da_funcao():
    nomes = {a.name for a in operar._arquivos_funcao()}
    assert {"function_app.py", "envio.py", "mensagem.py", "discord.py", "registro.py",
            "host.json", "requirements.txt", "raiz-postgres-azure.pem"} <= nomes


class Az:
    def __init__(self, listas: list[list[str]]) -> None:
        self.listas = listas
        self.chamadas: list[tuple[str, ...]] = []

    def __call__(self, *args: str) -> str:
        self.chamadas.append(args)
        if args[:3] == ("functionapp", "function", "list"):
            return json.dumps(self.listas.pop(0) if len(self.listas) > 1 else self.listas[0])
        return ""


def _preparar(monkeypatch, tmp_path, az: Az) -> dict:
    aplicados: dict = {}
    monkeypatch.setattr(operar, "_preparar_ambiente",
                        lambda: {"TF_VAR_subscription_id": "sub-1", "TF_VAR_ip_local": "1.2.3.4"})
    monkeypatch.setattr(operar, "saidas_terraform",
                        lambda: {"function_app_nome": "func-creditpulse-x"})
    monkeypatch.setattr(operar, "LOGS", tmp_path)

    def empacotar(destino):
        destino.write_bytes(b"zip")
        return destino

    monkeypatch.setattr(operar, "empacotar_funcao", empacotar)
    monkeypatch.setattr(operar, "az", az)
    monkeypatch.setattr(operar.time, "sleep", lambda s: None)

    def aplicar(env_tf):
        aplicados.update(env_tf)
        return 0

    monkeypatch.setattr(operar, "aplicar", aplicar)
    return aplicados


def test_funcao_publica_espera_as_duas_e_cria_a_assinatura(tmp_path, monkeypatch):
    az = Az([[], ["func-creditpulse-x/enviar_alerta"],
             ["func-creditpulse-x/enviar_alerta", "func-creditpulse-x/varrer_envios"]])
    aplicados = _preparar(monkeypatch, tmp_path, az)
    assert operar.main(["funcao"]) == 0
    publicar = next(c for c in az.chamadas if c[:4] == ("functionapp", "deployment", "source",
                                                         "config-zip"))
    assert publicar[publicar.index("-n") + 1] == "func-creditpulse-x"
    assert publicar[publicar.index("-g") + 1] == "rg-creditpulse"
    assert publicar[publicar.index("--src") + 1].endswith(".zip")
    assert sum(c[:3] == ("functionapp", "function", "list") for c in az.chamadas) == 3
    assert aplicados["TF_VAR_assinatura_alertas"] == "true"


def test_funcao_sem_as_duas_funcoes_falha_sem_criar_a_assinatura(tmp_path, monkeypatch):
    az = Az([["func-creditpulse-x/enviar_alerta"]])
    aplicados = _preparar(monkeypatch, tmp_path, az)
    monkeypatch.setattr(operar, "ESPERA_FUNCOES_S", 0)
    assert operar.main(["funcao"]) == 1
    assert aplicados == {}


def test_esperar_funcoes_desiste_no_prazo(monkeypatch):
    monkeypatch.setattr(operar, "az", Az([["app/enviar_alerta"]]))
    esperas: list[float] = []
    assert operar.esperar_funcoes("app", "sub", espera_s=0, dormir=esperas.append) is False


def test_funcao_sem_function_app_e_pre_condicao(tmp_path, monkeypatch):
    _preparar(monkeypatch, tmp_path, Az([[]]))
    monkeypatch.setattr(operar, "saidas_terraform", lambda: {})
    assert operar.main(["funcao"]) == 2


AS_DUAS = ["func-creditpulse-x/enviar_alerta", "func-creditpulse-x/varrer_envios"]


class AzSemChaveDoHost(Az):
    """O `config-zip` envia o pacote e falha só na consulta do estado (Flex Consumption)."""

    def __init__(self, listas: list[list[str]], mensagem: str) -> None:
        super().__init__(listas)
        self.mensagem = mensagem

    def __call__(self, *args: str) -> str:
        if args[:4] == ("functionapp", "deployment", "source", "config-zip"):
            self.chamadas.append(args)
            raise operar.Falha(f"az functionapp terminou com 3 ['ERROR: {self.mensagem}']")
        return super().__call__(*args)


def test_funcao_sem_chave_do_host_segue_pela_espera_das_funcoes(tmp_path, monkeypatch, capsys):
    az = AzSemChaveDoHost([AS_DUAS],
                          "Failed to fetch host key to check for function app status")
    aplicados = _preparar(monkeypatch, tmp_path, az)
    assert operar.main(["funcao"]) == 0
    assert aplicados["TF_VAR_assinatura_alertas"] == "true"
    assert "estado_da_publicacao_indisponivel" in capsys.readouterr().err


def test_funcao_sem_chave_do_host_e_sem_funcoes_falha(tmp_path, monkeypatch):
    az = AzSemChaveDoHost([[]], "Failed to fetch host key to check for function app status")
    aplicados = _preparar(monkeypatch, tmp_path, az)
    monkeypatch.setattr(operar, "ESPERA_FUNCOES_S", 0)
    assert operar.main(["funcao"]) == 1
    assert aplicados == {}


def test_funcao_com_outro_erro_do_az_falha(tmp_path, monkeypatch):
    az = AzSemChaveDoHost([AS_DUAS],
                          "Deployment failed")
    aplicados = _preparar(monkeypatch, tmp_path, az)
    assert operar.main(["funcao"]) == 1
    assert aplicados == {}
