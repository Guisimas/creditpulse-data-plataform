"""Executor das migrações versionadas dos bancos `oltp` e `serving`.

Uso: `python -m db.migrar [--banco oltp|serving] [--dsn DSN] [--pasta P] [--ate N] [--status]`

- `oltp` (padrão): arquivos `V###__descricao.sql` de `db/migrations/`.
- `serving` (fase 3): arquivos `S###__descricao.sql` de `db/migrations_serving/`,
  registrados na `public.migracao_aplicada` do próprio banco `serving`.
- Os arquivos são aplicados em ordem de versão.
- Cada arquivo roda numa transação própria: ou entra inteiro, ou nada muda.
- `public.migracao_aplicada` registra versão, nome, checksum e duração.
- Uma migração já aplicada cujo arquivo mudou interrompe a execução (saída 1).
- Um advisory lock serializa execuções simultâneas.
- `--ate N` aplica só as pendentes com versão ≤ N (fase 2).

Códigos de saída: 0 sucesso, 1 falha, 2 pré-condição (DSN ausente).
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import psycopg

from db.conexao import PreCondicao, dsn_admin, dsn_admin_serving
from db.log_json import Log

PASTA_PADRAO = Path(__file__).resolve().parent / "migrations"
PASTA_SERVING = Path(__file__).resolve().parent / "migrations_serving"
PADRAO_ARQUIVO = re.compile(r"^([VS])(\d{3,})__([a-z0-9_]+)\.sql$")
CHAVE_LOCK = 20261211  # advisory lock exclusivo do executor

REGISTRO_DDL = """
CREATE TABLE IF NOT EXISTS public.migracao_aplicada (
    versao          INTEGER     NOT NULL PRIMARY KEY,
    nome            TEXT        NOT NULL,
    checksum_sha256 CHAR(64)    NOT NULL,
    aplicada_em     TIMESTAMPTZ NOT NULL DEFAULT now(),
    duracao_ms      INTEGER     NOT NULL
)
"""

log = Log()


class ChecksumDivergente(Exception):
    pass


@dataclass(frozen=True)
class Migracao:
    versao: int
    nome: str
    caminho: Path
    checksum: str

    @property
    def sql(self) -> str:
        return self.caminho.read_text(encoding="utf-8")


def descobrir(pasta: Path) -> list[Migracao]:
    migracoes: dict[int, Migracao] = {}
    prefixos: set[str] = set()
    for caminho in sorted(pasta.glob("*.sql")):
        achado = PADRAO_ARQUIVO.match(caminho.name)
        if not achado:
            raise ValueError(
                f"nome de migração fora do padrão V###__descricao.sql ou S###__descricao.sql: "
                f"{caminho.name}"
            )
        prefixos.add(achado.group(1))
        versao = int(achado.group(2))
        if versao in migracoes:
            raise ValueError(f"versão {versao} repetida: {caminho.name}")
        checksum = hashlib.sha256(caminho.read_bytes()).hexdigest()
        migracoes[versao] = Migracao(versao, achado.group(3), caminho, checksum)
    if len(prefixos) > 1:
        raise ValueError(f"pasta {pasta.name} mistura migrações V### e S###")
    return [migracoes[v] for v in sorted(migracoes)]


def _aplicadas(conn: psycopg.Connection) -> dict[int, str]:
    linhas = conn.execute("SELECT versao, checksum_sha256 FROM public.migracao_aplicada").fetchall()
    return {versao: checksum for versao, checksum in linhas}


def migrar(dsn: str, pasta: Path = PASTA_PADRAO, ate: int | None = None) -> list[int]:
    """Aplica as migrações pendentes (até a versão `ate`, se dada); devolve as aplicadas agora."""
    migracoes = [m for m in descobrir(pasta) if ate is None or m.versao <= ate]
    aplicadas_agora: list[int] = []
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (CHAVE_LOCK,))
        try:
            conn.execute(REGISTRO_DDL)
            ja_aplicadas = _aplicadas(conn)
            for migracao in migracoes:
                if migracao.versao in ja_aplicadas:
                    if ja_aplicadas[migracao.versao] != migracao.checksum:
                        raise ChecksumDivergente(
                            f"{migracao.caminho.name[0]}{migracao.versao:03d} já aplicada, "
                            "mas o arquivo mudou; crie uma migração nova em vez de editar a antiga"
                        )
                    continue
                inicio = time.monotonic()
                with conn.transaction():
                    conn.execute(migracao.sql)
                    duracao = int((time.monotonic() - inicio) * 1000)
                    conn.execute(
                        "INSERT INTO public.migracao_aplicada "
                        "(versao, nome, checksum_sha256, duracao_ms) VALUES (%s, %s, %s, %s)",
                        (migracao.versao, migracao.nome, migracao.checksum, duracao),
                    )
                aplicadas_agora.append(migracao.versao)
                log.info(
                    "migracao_aplicada",
                    versao=migracao.versao,
                    nome=migracao.nome,
                    duracao_ms=duracao,
                )
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (CHAVE_LOCK,))
    log.info("migracoes_concluidas", aplicadas=len(aplicadas_agora), versoes=aplicadas_agora)
    return aplicadas_agora


def status(dsn: str, pasta: Path = PASTA_PADRAO) -> list[dict[str, object]]:
    migracoes = descobrir(pasta)
    with psycopg.connect(dsn, autocommit=True) as conn:
        existe = conn.execute("SELECT to_regclass('public.migracao_aplicada')").fetchone()[0]
        aplicadas = _aplicadas(conn) if existe else {}
    linhas = []
    for migracao in migracoes:
        if migracao.versao not in aplicadas:
            situacao = "pendente"
        elif aplicadas[migracao.versao] == migracao.checksum:
            situacao = "aplicada"
        else:
            situacao = "checksum_divergente"
        linhas.append(
            {
                "versao": migracao.versao,
                "nome": migracao.nome,
                "situacao": situacao,
                "checksum": migracao.checksum[:12],
            }
        )
    return linhas


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m db.migrar")
    parser.add_argument("--banco", choices=("oltp", "serving"), default="oltp")
    parser.add_argument("--dsn", help="conexão do administrador (padrão: montada do .env)")
    parser.add_argument("--pasta", type=Path, default=None)
    parser.add_argument("--status", action="store_true")
    parser.add_argument("--ate", type=int, help="aplica só as versões ≤ N")
    args = parser.parse_args(argv)
    pasta = args.pasta or (PASTA_SERVING if args.banco == "serving" else PASTA_PADRAO)
    try:
        dsn = args.dsn or (dsn_admin_serving() if args.banco == "serving" else dsn_admin())
        if args.status:
            for linha in status(dsn, pasta):
                log.info("migracao_status", banco=args.banco, **linha)
        else:
            migrar(dsn, pasta, ate=args.ate)
        return 0
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except (ChecksumDivergente, ValueError, psycopg.Error) as erro:
        log.erro("migracao_falhou", str(erro).strip().splitlines()[0])
        return 1


if __name__ == "__main__":
    sys.exit(main())
