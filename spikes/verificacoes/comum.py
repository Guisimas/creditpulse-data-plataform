"""Partes comuns às verificações que rodam notebooks no Databricks."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from spikes import registro
from spikes.config import NOTEBOOKS, RAIZ, gravar_json, nome_evidencia
from spikes.ferramentas import executar_notebook


def resultado_do_notebook(nome: str, parametros: dict[str, str], arquivo: str | None) -> dict:
    """Roda o notebook como job serverless ou lê o JSON copiado à mão (`--resultado`)."""
    if arquivo:
        caminho = Path(arquivo)
        caminho = caminho if caminho.is_absolute() else RAIZ / caminho
        return json.loads(caminho.read_text(encoding="utf-8"))
    return executar_notebook(NOTEBOOKS / f"{nome}.py", parametros)


def metodos_para_rodar(verificacao_id: str) -> list[str]:
    """Na segunda execução de uma série, só o método em série; senão a ordem completa."""
    em_serie = registro.metodo_em_serie(verificacao_id)
    return [em_serie] if em_serie else registro.METODOS[verificacao_id]


def guardar_evidencia(verificacao_id: str, numero: int, descricao: str, dados: Any) -> str:
    """Grava a evidência bruta e devolve o caminho da versão higienizada correspondente."""
    caminho = nome_evidencia(verificacao_id, numero, descricao, "json")
    gravar_json(caminho, dados)
    return f"spikes/evidencias/{caminho.name}"
