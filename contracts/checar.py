"""Checagem dos contratos no CI (FR-021, FR-022; research C9).

`python -m contracts checar --base <ref>`:

1. Valida todo `.avsc` de `contracts/` (JSON, Avro válido pelo `fastavro`, nome de subject
   conhecido). Inválido → vermelho.
2. Para cada arquivo alterado em relação à base:
   - removido ou renomeado → vermelho (remover contrato exige tópico `.v2` e ADR);
   - novo → só a validação do passo 1;
   - alterado → registra, num registro descartável e em ordem, todas as versões que o arquivo
     teve na história da base; define a regra do subject e testa o arquivo novo. No transitivo, o
     registro compara com todas as versões.
3. Enriquece a resposta do registro com um diff local de campos (removido, novo sem `default`,
   tipo alterado), para apontar contrato, campo e regra.

Sem base válida (primeiro push), só valida o formato. Saída: 0 verde, 1 vermelho, 2 pré-condição.
"""

from __future__ import annotations

import json
import subprocess
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import fastavro

from connect.log_json import Log
from contracts import convencoes as c
from contracts.registro import ErroRegistro, Registro

log = Log("contracts")
SEM_BASE = {"", "0" * 40}


@dataclass
class Resultado:
    verdes: list[str] = field(default_factory=list)
    vermelhos: list[dict[str, Any]] = field(default_factory=list)

    def falhar(self, evento: str, subject: str, arquivo: str, motivos: list[str],
               regra: str | None = None) -> None:
        item = {"subject": subject, "arquivo": arquivo, "regra": regra, "motivos": motivos}
        self.vermelhos.append(item | {"evento": evento})
        log.erro(evento, "; ".join(motivos), **item)


# ------------------------------------------------------------------ git


def _git(raiz: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=raiz, check=True, capture_output=True, text=True, encoding="utf-8"
    ).stdout


def base_valida(raiz: Path, base: str | None) -> bool:
    if base is None or base.strip() in SEM_BASE:
        return False
    try:
        _git(raiz, "rev-parse", "--verify", "--quiet", f"{base}^{{commit}}")
        return True
    except subprocess.CalledProcessError:
        return False


def alterados(raiz: Path, base: str, pasta_rel: str) -> list[tuple[str, str, str | None]]:
    """`(status, caminho na base, caminho novo)` dos `.avsc` alterados entre a base e o disco."""
    saida = _git(raiz, "diff", "--name-status", "-M", base, "--", pasta_rel)
    lista: list[tuple[str, str, str | None]] = []
    for linha in saida.splitlines():
        partes = linha.split("\t")
        status = partes[0][0]
        if not partes[1].endswith(".avsc"):
            continue
        if status == "R":
            lista.append(("R", partes[1], partes[2]))
        else:
            lista.append((status, partes[1], partes[1]))
    return lista


def historia(raiz: Path, base: str, caminho: str) -> list[Any]:
    """Versões do arquivo na história da base, da mais antiga à mais nova, sem repetições."""
    commits = _git(raiz, "log", "--reverse", "--format=%H", base, "--", caminho).split()
    versoes: list[Any] = []
    for sha in commits:
        try:
            texto = _git(raiz, "show", f"{sha}:{caminho}")
        except subprocess.CalledProcessError:
            continue  # o commit removeu o arquivo
        schema = json.loads(texto)
        if not versoes or versoes[-1] != schema:
            versoes.append(schema)
    return versoes


# ------------------------------------------------------------------ diff local


def _registros(schema: Any, namespace: str | None = None,
               achados: dict[str, list[dict[str, Any]]] | None = None) -> dict[str, list]:
    """Todos os registros nomeados de um schema: `nome completo → campos`."""
    achados = {} if achados is None else achados
    if isinstance(schema, list):
        for item in schema:
            _registros(item, namespace, achados)
    elif isinstance(schema, dict):
        tipo = schema.get("type")
        ns = schema.get("namespace", namespace)
        if tipo == "record":
            nome = schema["name"] if "." in schema["name"] else f"{ns}.{schema['name']}"
            achados[nome] = schema.get("fields", [])
            for campo in schema.get("fields", []):
                _registros(campo.get("type"), ns, achados)
        elif tipo in ("array", "map"):
            _registros(schema.get("items") or schema.get("values"), ns, achados)
        elif isinstance(tipo, dict | list):
            _registros(tipo, ns, achados)
    return achados


def diff_campos(antigo: Any, novo: Any) -> list[str]:
    motivos: list[str] = []
    regs_antigos, regs_novos = _registros(antigo), _registros(novo)
    for nome, campos in regs_antigos.items():
        if nome not in regs_novos:
            continue
        antes = {f["name"]: f for f in campos}
        depois = {f["name"]: f for f in regs_novos[nome]}
        curto = nome.rsplit(".", 1)[-1]
        for removido in antes.keys() - depois.keys():
            motivos.append(f"campo `{curto}.{removido}` removido")
        for novo_campo in depois.keys() - antes.keys():
            if "default" not in depois[novo_campo]:
                motivos.append(f"campo `{curto}.{novo_campo}` adicionado sem `default`")
        for comum in antes.keys() & depois.keys():
            if json.dumps(antes[comum]["type"], sort_keys=True) != json.dumps(
                depois[comum]["type"], sort_keys=True
            ) and not isinstance(antes[comum]["type"], dict | list):
                motivos.append(f"campo `{curto}.{comum}` mudou de tipo")
    return sorted(motivos)


def violacoes_da_politica(antigo: Any, novo: Any) -> list[str]:
    """Mudanças que a política do projeto trata como incompatíveis mesmo quando o Avro aceita.

    No BACKWARD do Avro, remover um campo é compatível (o leitor novo o ignora), mas a
    constituição (princípio I) e o PRD (seção 5) tratam remover ou mudar o tipo de um campo
    obrigatório como incompatível: exige tópico `.v2`, escrita dupla e ADR. Campos com `default`
    (opcionais) podem sair.
    """
    violacoes: list[str] = []
    regs_antigos, regs_novos = _registros(antigo), _registros(novo)
    for nome, campos in regs_antigos.items():
        if nome not in regs_novos:
            continue
        depois = {f["name"]: f for f in regs_novos[nome]}
        curto = nome.rsplit(".", 1)[-1]
        for campo in campos:
            if "default" in campo:
                continue
            if campo["name"] not in depois:
                violacoes.append(f"campo obrigatório `{curto}.{campo['name']}` removido")
            elif not isinstance(campo["type"], dict | list) and json.dumps(
                campo["type"]
            ) != json.dumps(depois[campo["name"]]["type"]):
                violacoes.append(f"campo obrigatório `{curto}.{campo['name']}` mudou de tipo")
    return sorted(violacoes)


# ------------------------------------------------------------------ checagem


def validar_formato(arquivos: list[Path], resultado: Resultado, raiz: Path) -> dict[Path, Any]:
    validos: dict[Path, Any] = {}
    for caminho in arquivos:
        rel = caminho.relative_to(raiz).as_posix() if caminho.is_relative_to(raiz) else str(caminho)
        try:
            subject = c.subject_de(caminho)
        except ValueError as erro:
            resultado.falhar("contrato_invalido", caminho.name, rel, [str(erro)])
            continue
        try:
            schema = json.loads(caminho.read_text(encoding="utf-8"))
            fastavro.parse_schema(schema)
        except (ValueError, fastavro.schema.SchemaParseException, TypeError, KeyError) as erro:
            resultado.falhar("contrato_invalido", subject, rel, [f"schema inválido: {erro}"])
            continue
        validos[caminho] = schema
    return validos


def checar_compatibilidade(registro: Registro, subject: str, versoes: list[Any],
                           novo: Any) -> tuple[bool, list[str]]:
    temporario = f"checagem-{uuid.uuid4().hex[:8]}-{subject}"
    try:
        registro.definir_regra(temporario, "NONE")
        for versao in versoes:
            registro.registrar(temporario, versao)
        registro.definir_regra(temporario, c.regra(subject))
        return registro.compativel(temporario, novo)
    finally:
        try:
            registro.apagar(temporario)
        except (ErroRegistro, OSError):
            pass


def checar(base: str | None, pasta: Path = c.PASTA, registro_url: str | None = None,
           raiz: Path | None = None) -> int:
    pasta = pasta.resolve()
    raiz = (raiz or Path(_git(pasta, "rev-parse", "--show-toplevel").strip())).resolve()
    resultado = Resultado()
    validos = validar_formato(c.arquivos(pasta), resultado, raiz)

    if not base_valida(raiz, base):
        log.aviso("checagem_sem_base", "sem base válida: só a validação de formato",
                  base=base)
    else:
        registro: Registro | None = None
        pasta_rel = pasta.relative_to(raiz).as_posix()
        for status, antigo_rel, novo_rel in alterados(raiz, base, pasta_rel):
            subject = c.subject_de(Path(antigo_rel))
            if status in ("D", "R"):
                resultado.falhar(
                    "contrato_removido", subject, antigo_rel,
                    ["remover ou renomear contrato exige tópico .v2, escrita dupla e ADR "
                     "(política de evolução, contracts/README.md)"],
                    c.regra(subject),
                )
                continue
            caminho_novo = raiz / novo_rel
            if status == "A" or caminho_novo not in validos:
                if caminho_novo in validos:
                    resultado.verdes.append(subject)
                continue
            versoes = historia(raiz, base, antigo_rel)
            if not versoes:
                resultado.verdes.append(subject)
                continue
            novo = validos[caminho_novo]
            politica = violacoes_da_politica(versoes[-1], novo)
            if politica:
                resultado.falhar(
                    "contrato_incompativel", subject, novo_rel,
                    politica + ["mudança incompatível pela política do projeto: crie um tópico "
                                ".v2 com escrita dupla e ADR (contracts/README.md)"],
                    c.regra(subject),
                )
                continue
            if registro is None:
                registro = Registro(registro_url)
                if not registro.disponivel():
                    log.erro("registro_inacessivel",
                             f"registro descartável fora do ar em {registro.url}")
                    return 2
            compativel, mensagens = checar_compatibilidade(registro, subject, versoes, novo)
            if compativel:
                resultado.verdes.append(subject)
                log.info("contrato_compativel", subject=subject, regra=c.regra(subject))
            else:
                motivos = diff_campos(versoes[-1], novo) + [f"registro: {m}" for m in mensagens]
                resultado.falhar("contrato_incompativel", subject, novo_rel,
                                 motivos or ["incompatível segundo o registro"], c.regra(subject))

    log.info("checagem_concluida", verdes=len(resultado.verdes),
             vermelhos=len(resultado.vermelhos), contratos=len(validos))
    for item in resultado.vermelhos:
        print(f"VERMELHO {item['subject']} ({item['regra'] or '-'}): " + "; ".join(item["motivos"]))
    return 1 if resultado.vermelhos else 0
