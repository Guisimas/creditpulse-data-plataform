"""Ferramenta dos contratos Avro.

Uso:
    python -m contracts checar    [--base REF] [--registro URL] [--pasta contracts]
    python -m contracts registrar [--registro URL]
    python -m contracts exportar  [--registro URL] [--pasta contracts]
    python -m contracts conferir  [--registro URL] [--pasta contracts]

Saída: 0 sucesso, 1 falha ou divergência, 2 pré-condição (registro inacessível).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from connect.log_json import Log
from connect.topicos import carregar
from contracts import convencoes as c
from contracts.registro import ErroRegistro, Registro

log = Log("contracts")


def _registro_ou_erro(url: str | None) -> Registro | None:
    registro = Registro(url)
    if not registro.disponivel():
        log.erro("registro_inacessivel", f"registro de schemas fora do ar em {registro.url}: "
                 "rode `make up`")
        return None
    return registro


def registrar(registro: Registro, pasta: Path = c.PASTA) -> int:
    """Define a regra de todos os subjects esperados e registra os contratos que não são de captura.

    Os de captura são registrados pelo Debezium; os de domínio, os validados e os internos (fase 3)
    vêm dos arquivos do repositório.

    Roda antes de o Debezium registrar os de captura (`cdc-up`). Se o registro recusar a regra de
    um subject que ainda não existe, cai para BACKWARD global (cobre os `cdc.*`) e aplica o
    transitivo só aos de domínio, depois de registrá-los (risco conhecido).
    """
    esperados = c.subjects_esperados(carregar())
    pendentes: list[str] = []
    for subject in esperados:
        try:
            registro.definir_regra(subject, c.regra(subject))
            log.info("compatibilidade_definida", subject=subject, regra=c.regra(subject))
        except ErroRegistro as erro:
            if erro.status not in (404, 422):
                raise
            pendentes.append(subject)
    if pendentes:
        registro.definir_regra(None, "BACKWARD")
        log.aviso("compatibilidade_global", "regra por subject recusada antes do registro; "
                  "BACKWARD global", subjects=len(pendentes))

    for caminho in c.arquivos(pasta):
        subject = c.subject_de(caminho)
        if c.grupo(subject) == "cdc":
            continue
        schema = json.loads(caminho.read_text(encoding="utf-8"))
        versao_id = registro.registrar(subject, schema)
        log.info("contrato_registrado", subject=subject, id=versao_id)
        if subject in pendentes:
            registro.definir_regra(subject, c.regra(subject))
            log.info("compatibilidade_definida", subject=subject, regra=c.regra(subject))
    return 0


def exportar(registro: Registro, pasta: Path = c.PASTA) -> int:
    """Grava a última versão de cada subject de captura do registro, em JSON canônico."""
    existentes = set(registro.subjects())
    faltando = []
    for subject in c.subjects_esperados(carregar()):
        if c.grupo(subject) != "cdc":
            continue
        if subject not in existentes:
            faltando.append(subject)
            continue
        destino = c.arquivo(subject, pasta)
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_text(c.canonico(registro.ultimo(subject)), encoding="utf-8", newline="\n")
        log.info("contrato_exportado", subject=subject, arquivo=destino.as_posix())
    if faltando:
        log.erro("contrato_ausente_no_registro", "subjects de captura ainda não registrados: "
                 "ligue a captura (make cdc-up) e gere eventos em todos os tópicos",
                 subjects=faltando)
        return 1
    return 0


def conferir(registro: Registro, pasta: Path = c.PASTA) -> int:
    """Compara os contratos de captura do repositório com o registro."""
    existentes = set(registro.subjects())
    divergencias = 0
    for subject in c.subjects_esperados(carregar()):
        if c.grupo(subject) != "cdc":
            continue
        caminho = c.arquivo(subject, pasta)
        if not caminho.exists():
            log.erro("contrato_divergente", subject=subject, motivo="ausente no repositório")
            divergencias += 1
            continue
        if subject not in existentes:
            log.erro("contrato_divergente", subject=subject, motivo="ausente no registro")
            divergencias += 1
            continue
        repo = json.loads(caminho.read_text(encoding="utf-8"))
        if c.canonico(repo) != c.canonico(registro.ultimo(subject)):
            log.erro("contrato_divergente", subject=subject,
                     motivo="schema diferente; rode `make contratos-exportar` e revise o diff")
            divergencias += 1
        else:
            log.info("contrato_confere", subject=subject)
    return 1 if divergencias else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m contracts")
    sub = parser.add_subparsers(dest="comando", required=True)
    for nome in ("checar", "registrar", "exportar", "conferir"):
        p = sub.add_parser(nome)
        p.add_argument("--registro", default=None)
        p.add_argument("--pasta", type=Path, default=c.PASTA)
        if nome == "checar":
            p.add_argument("--base", default=None)
    args = parser.parse_args(argv)

    if args.comando == "checar":
        from contracts.checar import checar

        return checar(args.base, args.pasta, args.registro)

    registro = _registro_ou_erro(args.registro)
    if registro is None:
        return 2
    try:
        if args.comando == "registrar":
            return registrar(registro, args.pasta)
        if args.comando == "exportar":
            return exportar(registro, args.pasta)
        return conferir(registro, args.pasta)
    except ErroRegistro as erro:
        log.erro(f"{args.comando}_falhou", str(erro))
        return 1


if __name__ == "__main__":
    sys.exit(main())
