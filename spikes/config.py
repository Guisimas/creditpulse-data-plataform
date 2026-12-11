"""Caminhos, nomes fixos e utilitários comuns da fase 0."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

RAIZ = Path(__file__).resolve().parent.parent
SPIKES = RAIZ / "spikes"
RESULTADOS = SPIKES / "resultados"
EVIDENCIAS = SPIKES / "evidencias"
BRUTO = EVIDENCIAS / "bruto"
DADOS = SPIKES / "dados"  # Parquet de teste gerado (reproduzível, fora do git)
SQL = SPIKES / "sql"
NOTEBOOKS = SPIKES / "databricks"
TF_DIR = SPIKES / "terraform"
ENV = RAIZ / ".env"
ADR = RAIZ / "docs" / "adr" / "009-viabilidade-fase-0.md"

RESOURCE_GROUP = "rg-creditpulse-spike"
APP_NOME = "creditpulse-spike"
SECRET_SCOPE = "spike"
PASTA_NOTEBOOKS = "creditpulse-spike"
CONTAINER = "spike"
CAMINHO_PARQUET = "cdc/teste/data=2026-12-09/parte-0.parquet"

V1 = "V1-escrita-serving"
V2 = "V2-leitura-adls"
V3 = "V3-cdc-debezium"
V4 = "V4-memoria-stack"
P3 = "P3-gratuidade-azure"
VERIFICACOES = (V1, V2, V3, V4, P3)
CURTO = {V1: "V1", V2: "V2", V3: "V3", V4: "V4", P3: "P3"}


def agora() -> datetime:
    return datetime.now(UTC)


def iso(momento: datetime) -> str:
    return momento.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def ler_iso(texto: str) -> datetime:
    return datetime.fromisoformat(texto.replace("Z", "+00:00"))


def ler_json(caminho: Path, padrao: Any = None) -> Any:
    if not caminho.exists():
        return padrao
    return json.loads(caminho.read_text(encoding="utf-8"))


def gravar_json(caminho: Path, dados: Any) -> None:
    caminho.parent.mkdir(parents=True, exist_ok=True)
    texto = json.dumps(dados, ensure_ascii=False, indent=2) + "\n"
    caminho.write_text(texto, encoding="utf-8", newline="\n")


def ler_env(caminho: Path = ENV) -> dict[str, str]:
    """Lê um arquivo KEY=valor simples, ignorando comentários."""
    valores: dict[str, str] = {}
    if not caminho.exists():
        return valores
    for linha in caminho.read_text(encoding="utf-8").splitlines():
        linha = linha.strip()
        if not linha or linha.startswith("#") or "=" not in linha:
            continue
        chave, valor = linha.split("=", 1)
        valores[chave.strip()] = valor.strip().strip('"').strip("'")
    return valores


def esvaziar_env(caminho: Path = ENV) -> int:
    """Apaga os valores do .env, mantendo só as chaves. Devolve quantos foram apagados."""
    if not caminho.exists():
        return 0
    saida, apagados = [], 0
    for linha in caminho.read_text(encoding="utf-8").splitlines():
        conteudo = linha.strip()
        if conteudo and not conteudo.startswith("#") and "=" in conteudo:
            chave, valor = conteudo.split("=", 1)
            if valor.strip():
                apagados += 1
            saida.append(f"{chave.strip()}=")
        else:
            saida.append(linha)
    caminho.write_text("\n".join(saida) + "\n", encoding="utf-8", newline="\n")
    return apagados


def nome_evidencia(verificacao_id: str, numero: int, descricao: str, extensao: str) -> Path:
    """Caminho de uma evidência bruta, no padrão que o higienizador e o ADR reconhecem."""
    return BRUTO / f"{CURTO[verificacao_id]}-exec{numero}-{descricao}.{extensao}"
