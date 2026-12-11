"""Registro de veredito das verificações (contrato `spikes/veredito.schema.json`).

Regras (data model, FR-002, FR-003, FR-011):
- `aprovado` exige duas execuções seguidas com sucesso, com o mesmo método e sem falha entre
  elas; trocar de método reinicia a contagem; execuções descartadas não contam.
- `aprovado_com_excecao` só existe na V3 e exige exceção de privilégio concedida antes da série.
- `reprovado` só vale depois que todos os métodos permitidos falharam.
"""

from __future__ import annotations

import json
from functools import cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

from spikes.config import (
    P3,
    RESULTADOS,
    SPIKES,
    V1,
    V2,
    V3,
    V4,
    agora,
    gravar_json,
    iso,
    ler_iso,
    ler_json,
)
from spikes.higienizar import mascarar

SCHEMA = SPIKES / "veredito.schema.json"
FINAIS = frozenset({"aprovado", "aprovado_com_excecao", "reprovado"})
CLASSES_ERRO = ("rede", "autorizacao", "plataforma", "dados", "outro")

# Ordem dos métodos permitidos (FR-016, FR-018). A ordem orienta os notebooks.
METODOS: dict[str, list[str]] = {
    V1: ["spark-jdbc", "python-psycopg"],
    V2: ["sp+spark", "sp+python", "sas+spark", "sas+python"],
    V3: ["debezium-pgoutput"],
    V4: ["docker-stats"],
    P3: ["conferencia-portal"],
}


class RegistroInvalido(ValueError):
    """O registro ou a execução não cumpre o contrato."""


@cache
def _validador() -> Draft202012Validator:
    schema = json.loads(SCHEMA.read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def validar(registro: dict[str, Any]) -> None:
    erros = sorted(_validador().iter_errors(registro), key=lambda e: list(e.path))
    if erros:
        detalhes = "; ".join(
            f"{'/'.join(map(str, e.path)) or '(raiz)'}: {e.message}" for e in erros
        )
        raise RegistroInvalido(detalhes)


def caminho(verificacao_id: str, diretorio: Path | None = None) -> Path:
    return (diretorio or RESULTADOS) / f"{verificacao_id}.json"


def carregar(verificacao_id: str, diretorio: Path | None = None) -> dict[str, Any]:
    if verificacao_id not in METODOS:
        raise RegistroInvalido(f"verificação desconhecida: {verificacao_id}")
    padrao = {
        "verificacao_id": verificacao_id,
        "veredito": "pendente",
        "metodo_adotado": None,
        "execucoes": [],
    }
    return ler_json(caminho(verificacao_id, diretorio), padrao)


def salvar(registro: dict[str, Any], diretorio: Path | None = None) -> None:
    registro["veredito"], registro["metodo_adotado"] = calcular_veredito(registro)
    validar(registro)
    gravar_json(caminho(registro["verificacao_id"], diretorio), registro)


def _excecao_antes(registro: dict[str, Any], inicio_da_serie: str) -> bool:
    concessoes = [e["concedida_em"] for e in registro.get("excecoes", []) if e.get("concedida_em")]
    return bool(concessoes) and min(map(ler_iso, concessoes)) <= ler_iso(inicio_da_serie)


def calcular_veredito(registro: dict[str, Any]) -> tuple[str, str | None]:
    """Devolve (veredito, método adotado) a partir das execuções."""
    vid = registro["verificacao_id"]
    validas = [e for e in registro.get("execucoes", []) if not e.get("descartada")]
    if not validas:
        return "pendente", None
    ultima = validas[-1]
    if ultima["sucesso"]:
        serie = []
        for execucao in reversed(validas):
            if not execucao["sucesso"] or execucao["metodo"] != ultima["metodo"]:
                break
            serie.append(execucao)
        if len(serie) < 2:
            return "aprovado_parcial", None
        if vid == V3 and _excecao_antes(registro, serie[-1]["inicio"]):
            return "aprovado_com_excecao", ultima["metodo"]
        return "aprovado", ultima["metodo"]
    falhos = {e["metodo"] for e in validas if not e["sucesso"]}
    if set(METODOS[vid]) <= falhos:
        return "reprovado", None
    return "falhou", None


def metodo_em_serie(verificacao_id: str, diretorio: Path | None = None) -> str | None:
    """Método da série em andamento (última execução válida com sucesso), se houver."""
    validas = [
        e for e in carregar(verificacao_id, diretorio)["execucoes"] if not e.get("descartada")
    ]
    if validas and validas[-1]["sucesso"]:
        return validas[-1]["metodo"]
    return None


def proximo_numero(verificacao_id: str, diretorio: Path | None = None) -> int:
    execucoes = carregar(verificacao_id, diretorio)["execucoes"]
    return max((e["numero"] for e in execucoes), default=0) + 1


def anexar_execucao(
    verificacao_id: str, bloco: dict[str, Any], diretorio: Path | None = None
) -> dict[str, Any]:
    """Valida o bloco de uma execução, anexa ao registro e recalcula o veredito."""
    registro = carregar(verificacao_id, diretorio)
    execucao = dict(bloco)
    execucao.pop("verificacao_id", None)
    if execucao.get("metodo") not in METODOS[verificacao_id]:
        raise RegistroInvalido(
            f"método {execucao.get('metodo')!r} não permitido em {verificacao_id}: "
            f"{METODOS[verificacao_id]}"
        )
    if not execucao.get("sucesso"):
        if not execucao.get("erro") or execucao.get("classe_erro") not in CLASSES_ERRO:
            raise RegistroInvalido("execução com falha exige `erro` e `classe_erro` válidos")
    if execucao.get("erro"):
        execucao["erro"] = mascarar(str(execucao["erro"]))[:2000]
    for campo in ("inicio", "fim"):
        if campo not in execucao:
            raise RegistroInvalido(f"execução sem `{campo}`")
    if ler_iso(execucao["fim"]) < ler_iso(execucao["inicio"]):
        raise RegistroInvalido("`fim` anterior ao `inicio`")
    execucao["numero"] = max((e["numero"] for e in registro["execucoes"]), default=0) + 1
    execucao.setdefault("descartada", False)
    registro["execucoes"].append(execucao)
    salvar(registro, diretorio)
    return registro


def descartar_execucoes_apos(
    verificacao_id: str, limite: str, diretorio: Path | None = None, ate: str | None = None
) -> list[int]:
    """Marca como descartadas as execuções iniciadas depois de `limite` (e antes de `ate`)."""
    registro = carregar(verificacao_id, diretorio)
    descartadas = []
    for execucao in registro["execucoes"]:
        inicio = ler_iso(execucao["inicio"])
        if inicio > ler_iso(limite) and (ate is None or inicio <= ler_iso(ate)):
            execucao["descartada"] = True
            descartadas.append(execucao["numero"])
    if descartadas:
        salvar(registro, diretorio)
    return descartadas


def registrar_excecao(
    verificacao_id: str, permissao: str, erro_original: str, diretorio: Path | None = None
) -> dict[str, Any]:
    registro = carregar(verificacao_id, diretorio)
    registro.setdefault("excecoes", []).append(
        {
            "permissao": permissao,
            "erro_original": mascarar(erro_original)[:2000],
            "concedida_em": iso(agora()),
            "revogada_em": None,
        }
    )
    salvar(registro, diretorio)
    return registro


def revogar_excecoes(verificacao_id: str, diretorio: Path | None = None) -> int:
    registro = carregar(verificacao_id, diretorio)
    ativas = [e for e in registro.get("excecoes", []) if not e.get("revogada_em")]
    for excecao in ativas:
        excecao["revogada_em"] = iso(agora())
    if ativas:
        salvar(registro, diretorio)
    return len(ativas)


def excecoes_ativas(verificacao_id: str, diretorio: Path | None = None) -> list[dict[str, Any]]:
    registro = carregar(verificacao_id, diretorio)
    return [e for e in registro.get("excecoes", []) if not e.get("revogada_em")]


def veredito_final(verificacao_id: str, diretorio: Path | None = None) -> str | None:
    veredito = carregar(verificacao_id, diretorio)["veredito"]
    return veredito if veredito in FINAIS else None
