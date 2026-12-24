"""Parte 4 da reconciliação: o arquivo Parquet da sessão contra os tópicos validados.

Uso: `python -m flink.reconciliar --so-arquivo [--sessao ID]` (`make arquivo-conferir`).

- O arquivo é lido do ADLS (container `bronze`, `historico/cdc/<tabela>/`) com a identidade do
  operador (`az login`, `DefaultAzureCredential`), ou de um diretório local (`ARQUIVO_LOCAL`, nos
  testes). Só os arquivos confirmados contam: os em andamento começam com `.` e o `_SUCCESS`
  com `_`.
- A sessão: o Redpanda não guarda dados entre sessões (sem volume), então as mensagens dos tópicos
  `valido.core.*` são as da sessão. No arquivo, a sessão são as linhas cujo `sessao_id` (início do
  job `arquivamento`) é posterior ao corte: a mensagem validada mais antiga menos 10 min. Assim um
  `flink-down`/`flink-up` no meio da sessão, que gera outro `sessao_id`, continua na conta.
  `--sessao` com um `sessao_id` existente no arquivo restringe a ele.
- Cada tabela compara as linhas arquivadas com as mensagens não nulas do tópico (o tombstone não
  vai ao arquivo).
"""

from __future__ import annotations

import io
import os
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from flink.contratos import TABELAS
from flink.log_json import Log

PREFIXO = "historico/cdc"
CONTAINER = "bronze"
FOLGA_CORTE = timedelta(minutes=10)

log = Log()


def _confirmado(nome: str) -> bool:
    return not nome.startswith((".", "_"))


def _sessoes_do_parquet(origem: Any) -> Counter[str]:
    import pyarrow.parquet as pq

    tabela = pq.read_table(origem, columns=["sessao_id"])
    return Counter(str(s) for s in tabela.column("sessao_id").to_pylist())


def _somar(por_arquivo: Iterable[Counter[str]]) -> Counter[str]:
    total: Counter[str] = Counter()
    for c in por_arquivo:
        total.update(c)
    return total


# ------------------------------------------------------------------ leitura do arquivo


def contagens_local(raiz: Path) -> dict[str, Counter[str]]:
    """`tabela → linhas por sessao_id` de um diretório local com a mesma estrutura do ADLS."""
    saida: dict[str, Counter[str]] = {}
    for tabela in TABELAS:
        pasta = Path(raiz) / PREFIXO / tabela
        arquivos = (p for p in pasta.rglob("*") if p.is_file() and _confirmado(p.name)
                    and not any(_parte.startswith(".") for _parte in p.relative_to(pasta).parts))
        saida[tabela] = _somar(_sessoes_do_parquet(p) for p in sorted(arquivos))
    return saida


def _arquivos_adls(conta: str, tabela: str) -> Iterator[bytes]:
    from azure.identity import DefaultAzureCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    servico = DataLakeServiceClient(f"https://{conta}.dfs.core.windows.net",
                                    credential=DefaultAzureCredential())
    sistema = servico.get_file_system_client(CONTAINER)
    for caminho in sistema.get_paths(path=f"{PREFIXO}/{tabela}", recursive=True):
        nome = caminho.name.rsplit("/", 1)[-1]
        if caminho.is_directory or not _confirmado(nome):
            continue
        yield sistema.get_file_client(caminho.name).download_file().readall()


def contagens_adls(conta: str) -> dict[str, Counter[str]]:
    saida: dict[str, Counter[str]] = {}
    for tabela in TABELAS:
        try:
            arquivos = list(_arquivos_adls(conta, tabela))
        except Exception as erro:  # pasta ainda inexistente: nenhuma linha
            if type(erro).__name__ != "ResourceNotFoundError":
                raise
            arquivos = []
        saida[tabela] = _somar(_sessoes_do_parquet(io.BytesIO(b)) for b in arquivos)
    return saida


def sessoes_desde(achadas: Iterable[str], corte: str | None) -> set[str]:
    """Os `sessao_id` a partir do corte (ISO-8601); sem corte, só a sessão mais recente."""
    todas = sorted(set(achadas))
    if not todas:
        return set()
    if corte is None:
        return {todas[-1]}
    limite = _instante(corte)
    return {s for s in todas if _instante(s) >= limite}


def _instante(texto: str) -> datetime:
    return datetime.fromisoformat(texto.replace("Z", "+00:00"))


def filtrar(contagens: Mapping[str, Counter[str]], sessoes: set[str]) -> dict[str, int]:
    return {t: sum(n for s, n in contagens.get(t, Counter()).items() if s in sessoes)
            for t in TABELAS}


def contar_local(raiz: Path, sessoes: set[str]) -> dict[str, int]:
    return filtrar(contagens_local(raiz), sessoes)


# ------------------------------------------------------------------ tópicos


def contar_mensagens(valores: Mapping[str, Iterable[bytes | None]]) -> dict[str, int]:
    """`tabela → mensagens não nulas` de `valido.core.<tabela>`."""
    return {t: sum(1 for v in valores.get(f"valido.core.{t}", ()) if v is not None)
            for t in TABELAS}


def comparar(linhas: Mapping[str, int], mensagens: Mapping[str, int]) -> dict[str, dict[str, int]]:
    return {t: {"linhas": linhas.get(t, 0), "mensagens": mensagens.get(t, 0),
                "diferenca": linhas.get(t, 0) - mensagens.get(t, 0)} for t in TABELAS}


def ler_topicos(bootstrap: str) -> tuple[dict[str, list[bytes | None]], int | None]:
    """Os valores de cada tópico validado e o timestamp (ms) da mensagem mais antiga."""
    from flink.falhas import KafkaReal

    kafka = KafkaReal(bootstrap)
    valores: dict[str, list[bytes | None]] = {}
    mais_antiga: int | None = None
    for tabela in TABELAS:
        topico = f"valido.core.{tabela}"
        lidas = kafka.ler(topico)
        valores[topico] = [m.valor for m in lidas]
        for m in lidas:
            if m.timestamp_ms > 0 and (mais_antiga is None or m.timestamp_ms < mais_antiga):
                mais_antiga = m.timestamp_ms
    return valores, mais_antiga


# ------------------------------------------------------------------ comando


def reconciliar_arquivo(sessao: str | None = None,
                        ambiente: Mapping[str, str] | None = None) -> dict[str, dict[str, int]]:
    from flink.reconciliar import PreCondicao

    ambiente = os.environ if ambiente is None else ambiente
    local = ambiente.get("ARQUIVO_LOCAL")
    conta = ambiente.get("ADLS_CONTA")
    if not local and not conta:
        raise PreCondicao("ADLS_CONTA ausente no .env: rode `make env`")
    bootstrap = ambiente.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092")
    valores, mais_antiga = ler_topicos(bootstrap)
    contagens = contagens_local(Path(local)) if local else contagens_adls(conta or "")
    achadas = {s for c in contagens.values() for s in c}
    if sessao and sessao in achadas:
        sessoes = {sessao}
    else:
        corte = None
        if mais_antiga is not None:
            inicio = datetime.fromtimestamp(mais_antiga / 1000, UTC) - FOLGA_CORTE
            corte = inicio.isoformat()
        sessoes = sessoes_desde(achadas, corte)
    log.info("arquivo_lido", sessoes=sorted(sessoes), origem="local" if local else "adls")
    return comparar(filtrar(contagens, sessoes), contar_mensagens(valores))
