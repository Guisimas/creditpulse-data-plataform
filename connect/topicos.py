"""Cria e corrige os tópicos do Redpanda a partir de `connect/topicos.toml` (FR-016; research C4).

Uso: `python -m connect.topicos [--arquivo connect/topicos.toml]`

- Cria os tópicos que faltam, com partições, retenção e política de limpeza do arquivo.
- Corrige `retention.ms` e `cleanup.policy` divergentes num tópico existente.
- Partições divergentes num tópico existente são erro (saída 1): não dá para reduzi-las.

Variável `KAFKA_BOOTSTRAP` (padrão `127.0.0.1:19092`). Saída: 0 sucesso, 1 falha.
"""

from __future__ import annotations

import argparse
import os
import sys
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from connect.log_json import Log

ARQUIVO_PADRAO = Path(__file__).resolve().parent / "topicos.toml"
DIA_MS = 24 * 3600 * 1000

log = Log("connect")


@dataclass(frozen=True)
class Topico:
    nome: str
    particoes: int
    retencao_ms: int
    cleanup_policy: str
    schema: bool

    @property
    def configs(self) -> dict[str, str]:
        return {"retention.ms": str(self.retencao_ms), "cleanup.policy": self.cleanup_policy}


@dataclass(frozen=True)
class Existente:
    particoes: int
    configs: dict[str, str]


@dataclass
class Plano:
    criar: list[Topico] = field(default_factory=list)
    corrigir: dict[str, dict[str, str]] = field(default_factory=dict)
    ok: list[str] = field(default_factory=list)
    erros: list[str] = field(default_factory=list)


def carregar(caminho: Path = ARQUIVO_PADRAO) -> list[Topico]:
    dados = tomllib.loads(caminho.read_text(encoding="utf-8"))
    politica = dados.get("padrao", {}).get("cleanup_policy", "delete")
    vistos: set[str] = set()
    lista: list[Topico] = []
    for bloco in dados.get("topico", []):
        nome = bloco["nome"]
        if nome in vistos:
            raise ValueError(f"tópico repetido em {caminho.name}: {nome}")
        vistos.add(nome)
        lista.append(
            Topico(
                nome=nome,
                particoes=int(bloco["particoes"]),
                retencao_ms=int(bloco["retencao_dias"]) * DIA_MS,
                cleanup_policy=bloco.get("cleanup_policy", politica),
                schema=bool(bloco.get("schema", True)),
            )
        )
    return lista


def planejar(desejados: list[Topico], existentes: dict[str, Existente]) -> Plano:
    plano = Plano()
    for topico in desejados:
        atual = existentes.get(topico.nome)
        if atual is None:
            plano.criar.append(topico)
            continue
        if atual.particoes != topico.particoes:
            plano.erros.append(
                f"{topico.nome}: {atual.particoes} partições no broker, {topico.particoes} no "
                "arquivo; recrie a stack (make down; make up) em vez de alterar"
            )
            continue
        mudancas = {k: v for k, v in topico.configs.items() if atual.configs.get(k) != v}
        if mudancas:
            plano.corrigir[topico.nome] = mudancas
        else:
            plano.ok.append(topico.nome)
    return plano


# ------------------------------------------------------------------ acesso ao broker


def admin_padrao() -> Any:
    from confluent_kafka.admin import AdminClient

    return AdminClient({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092")})


def ler_existentes(admin: Any) -> dict[str, Existente]:
    from confluent_kafka.admin import ConfigResource, ResourceType

    metadados = admin.list_topics(timeout=15).topics
    nomes = [n for n in metadados if not n.startswith("_") or n.startswith("__debezium")]
    if not nomes:
        return {}
    recursos = [ConfigResource(ResourceType.TOPIC, n) for n in nomes]
    configs: dict[str, dict[str, str]] = {}
    for recurso, futuro in admin.describe_configs(recursos).items():
        entradas = futuro.result(timeout=15)
        configs[recurso.name] = {k: v.value for k, v in entradas.items() if v.value is not None}
    return {n: Existente(len(metadados[n].partitions), configs.get(n, {})) for n in nomes}


def criar(admin: Any, lista: list[Topico]) -> None:
    from confluent_kafka.admin import NewTopic

    novos = [
        NewTopic(t.nome, num_partitions=t.particoes, replication_factor=1, config=t.configs)
        for t in lista
    ]
    for nome, futuro in admin.create_topics(novos, request_timeout=30).items():
        futuro.result()
        topico = next(t for t in lista if t.nome == nome)
        log.info("topico_criado", topico=nome, particoes=topico.particoes,
                 retencao_ms=topico.retencao_ms)


def corrigir(admin: Any, mudancas: dict[str, dict[str, str]]) -> None:
    from confluent_kafka.admin import (
        AlterConfigOpType,
        ConfigEntry,
        ConfigResource,
        ResourceType,
    )

    recursos = [
        ConfigResource(
            ResourceType.TOPIC,
            nome,
            incremental_configs=[
                ConfigEntry(k, v, incremental_operation=AlterConfigOpType.SET)
                for k, v in valores.items()
            ],
        )
        for nome, valores in mudancas.items()
    ]
    for recurso, futuro in admin.incremental_alter_configs(recursos).items():
        futuro.result(timeout=30)
        log.info("topico_corrigido", topico=recurso.name, alteracoes=mudancas[recurso.name])


def sincronizar(admin: Any, desejados: list[Topico]) -> Plano:
    plano = planejar(desejados, ler_existentes(admin))
    if plano.criar:
        criar(admin, plano.criar)
    if plano.corrigir:
        corrigir(admin, plano.corrigir)
    for nome in plano.ok:
        log.info("topico_ok", topico=nome)
    for erro in plano.erros:
        log.erro("topico_divergente", erro)
    return plano


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m connect.topicos")
    parser.add_argument("--arquivo", type=Path, default=ARQUIVO_PADRAO)
    args = parser.parse_args(argv)
    try:
        plano = sincronizar(admin_padrao(), carregar(args.arquivo))
    except Exception as erro:  # erro do broker: mensagem curta, sem trace
        log.erro("topicos_falhou", f"{type(erro).__name__}: {erro}")
        return 1
    return 1 if plano.erros else 0


if __name__ == "__main__":
    sys.exit(main())
