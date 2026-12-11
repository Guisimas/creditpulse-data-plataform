"""Higienização de evidências (FR-015).

Lê `spikes/evidencias/bruto/`, grava a versão mascarada em `spikes/evidencias/` e falha se
sobrar padrão sensível nas evidências ou nos registros versionados. Capturas de tela não são
copiadas: a versão tarjada à mão entra em `spikes/evidencias/` e fica listada para revisão.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

from spikes.config import BRUTO, CURTO, EVIDENCIAS, RAIZ, RESULTADOS, gravar_json
from spikes.log import Log

# (nome, expressão, substituto). A ordem importa: strings de conexão antes de e-mail e host.
# Valores já mascarados começam com "<" e não casam de novo.
_CHAVES = r"password|senha|pwd|secret|client_secret|token|access_token|sas_token|accountkey"
PADROES: list[tuple[str, re.Pattern[str], str]] = [
    ("string_conexao", re.compile(r"(?:jdbc:)?postgres(?:ql)?://[^\s\"'<>]+"), "<string-conexao>"),
    ("chave_json", re.compile(rf'(?i)("(?:{_CHAVES})"\s*:\s*")(?!<)[^"]+(")'), r"\1<mascarado>\2"),
    (
        "chave_valor",
        re.compile(rf"(?i)\b({_CHAVES})(\s*[=:]\s*)([\"']?)(?!<)([^\s\"'&;,]+)"),
        r"\1\2\3<mascarado>",
    ),
    ("sas_sig", re.compile(r"(?i)\bsig=(?!<)[^&\s\"']+"), "sig=<mascarado>"),
    ("bearer", re.compile(r"(?i)\bbearer\s+(?!<)[A-Za-z0-9\-._~+/]+=*"), "Bearer <mascarado>"),
    ("jwt", re.compile(r"\beyJ[\w-]{10,}\.[\w-]{10,}\.[\w-]{10,}"), "<token>"),
    ("token_databricks", re.compile(r"\bdapi[0-9a-f]{32}(?:-\d)?\b"), "<token>"),
    (
        "url_workspace",
        re.compile(
            r"https?://[\w.-]+\.(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)"
            r"[^\s\"'<>]*"
        ),
        "<url-workspace>",
    ),
    (
        "host",
        re.compile(
            r"\b[\w-]+(?:\.[\w-]+)*\.(?:postgres\.database\.azure\.com|dfs\.core\.windows\.net|"
            r"blob\.core\.windows\.net|cloud\.databricks\.com|azuredatabricks\.net|"
            r"vault\.azure\.net)\b"
        ),
        "<host>",
    ),
    ("email", re.compile(r"\b[\w.+-]+@[\w-]+(?:\.[\w-]+)+\b"), "<email>"),
    (
        "guid",
        re.compile(
            r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
        ),
        "<guid>",
    ),
    (
        "id_workspace",
        re.compile(r"(?i)\b(workspace[_ ]?id|[?&]o)(\s*[=:]\s*\"?)(\d{8,})"),
        r"\1\2<id-workspace>",
    ),
    (
        "ipv4",
        re.compile(r"\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b"),
        "<ip>",
    ),
]

EXTENSOES_TEXTO = {".log", ".txt", ".json", ".csv", ".md", ".out", ".yml", ".yaml"}
EXTENSOES_IMAGEM = {".png", ".jpg", ".jpeg", ".gif", ".bmp", ".webp"}
_EXECUCAO = re.compile(r"^(V[1-4]|P3)-exec(\d+)-")
_VERIFICACAO_POR_CURTO = {curto: vid for vid, curto in CURTO.items()}


def mascarar(texto: str) -> str:
    for _, padrao, substituto in PADROES:
        texto = padrao.sub(substituto, texto)
    return texto


def encontrar_sensiveis(texto: str) -> list[str]:
    """Nomes dos padrões sensíveis que ainda aparecem no texto."""
    return [nome for nome, padrao, _ in PADROES if padrao.search(texto)]


def tipo_evidencia(caminho: Path) -> str:
    sufixo = caminho.suffix.lower()
    if sufixo in EXTENSOES_IMAGEM:
        return "captura"
    if sufixo == ".csv":
        return "csv"
    if sufixo in {".log", ".out"}:
        return "log"
    return "saida_teste"


def execucao_da_evidencia(caminho: Path) -> str | None:
    """`V1-exec2-consulta.json` → `V1-escrita-serving#2`."""
    achado = _EXECUCAO.match(caminho.name)
    if not achado:
        return None
    return f"{_VERIFICACAO_POR_CURTO[achado.group(1)]}#{achado.group(2)}"


def _dentro(caminho: Path, pasta: Path) -> bool:
    try:
        caminho.resolve().relative_to(pasta.resolve())
        return True
    except ValueError:
        return False


def processar(
    bruto: Path = BRUTO, destino: Path = EVIDENCIAS, registros: Path = RESULTADOS
) -> dict[str, list]:
    """Mascara as evidências brutas e confere o que será versionado."""
    relatorio: dict[str, list] = {"higienizadas": [], "capturas_para_revisar": [], "falhas": []}
    manifesto = []
    for origem in sorted(p for p in bruto.rglob("*") if p.is_file()):
        relativo = origem.relative_to(bruto)
        if origem.suffix.lower() in EXTENSOES_IMAGEM:
            relatorio["capturas_para_revisar"].append(str(relativo))
            continue
        if origem.suffix.lower() not in EXTENSOES_TEXTO:
            relatorio["falhas"].append(f"{relativo}: formato não suportado")
            continue
        alvo = destino / relativo
        if not _dentro(alvo, destino) or _dentro(alvo, bruto):
            relatorio["falhas"].append(f"{relativo}: destino fora de spikes/evidencias/")
            continue
        texto = mascarar(origem.read_text(encoding="utf-8", errors="replace"))
        alvo.parent.mkdir(parents=True, exist_ok=True)
        alvo.write_text(texto, encoding="utf-8", newline="\n")
        relatorio["higienizadas"].append(str(relativo))

    # Confere tudo o que será versionado: evidências fora de bruto/ e registros de resultado.
    versionaveis = [p for p in destino.rglob("*") if p.is_file() and not _dentro(p, bruto)]
    versionaveis += [p for p in registros.glob("*.json")] if registros.exists() else []
    for arquivo in sorted(set(versionaveis)):
        if arquivo.name == "manifesto.json":
            continue
        if arquivo.suffix.lower() in EXTENSOES_TEXTO:
            sobras = encontrar_sensiveis(arquivo.read_text(encoding="utf-8", errors="replace"))
            if sobras:
                relatorio["falhas"].append(f"{arquivo.name}: ainda contém {', '.join(sobras)}")
                continue
        if _dentro(arquivo, destino):
            manifesto.append(
                {
                    "arquivo": arquivo.resolve().relative_to(RAIZ.resolve()).as_posix()
                    if _dentro(arquivo, RAIZ)
                    else arquivo.as_posix(),
                    "tipo": tipo_evidencia(arquivo),
                    "execucao": execucao_da_evidencia(arquivo),
                    "higienizada": True,
                    "revisado_em": None,
                }
            )
    gravar_json(destino / "manifesto.json", manifesto)
    return relatorio


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    log = Log()
    relatorio = processar()
    for nome in relatorio["higienizadas"]:
        log.info("evidência higienizada", arquivo=nome)
    for nome in relatorio["capturas_para_revisar"]:
        log.aviso(
            "captura de tela: tarjar à mão e salvar a versão revisada em spikes/evidencias/",
            arquivo=nome,
        )
    for falha in relatorio["falhas"]:
        log.erro("padrão sensível ou arquivo inválido", detalhe=falha)
    return 1 if relatorio["falhas"] else 0


if __name__ == "__main__":
    sys.exit(main())
