"""Contratos validados e recurso de produtos gerados a partir das fontes.

Uso: `python -m flink.contratos gerar | conferir | produtos`

- `gerar`: escreve `contracts/valido/valido.core.<tabela>-{key,value}.avsc` a partir dos contratos
  de captura (`contracts/cdc/`), com os tipos convertidos e os
  metadados do validador, e `flink/src/main/resources/produtos.csv` a partir da migração V004.
  Gera também `flink/sql/arquivamento.sql`, com as colunas de cada contrato.
- `conferir`: falha (saída 1) se algum arquivo gerado estiver desatualizado (CI).
- `produtos`: escreve só o `produtos.csv`.

Saída: 0 em dia (ou escrito), 1 divergente.
"""

from __future__ import annotations

import argparse
import copy
import json
import re
import sys
from pathlib import Path
from typing import Any

from contracts import convencoes as c
from flink.log_json import Log

RAIZ = Path(__file__).resolve().parent.parent
PRODUTOS = RAIZ / "flink" / "src" / "main" / "resources" / "produtos.csv"
ARQUIVAMENTO = RAIZ / "flink" / "sql" / "arquivamento.sql"
V004 = RAIZ / "db" / "migrations" / "V004__core_produto_carga.sql"
TABELAS = ("cliente", "proposta", "contrato", "parcela", "pagamento", "calendario_operacional")
NAMESPACE = "br.com.creditpulse.valido.core"

TIMESTAMP = {"type": "long", "logicalType": "timestamp-millis"}
DATA = {"type": "int", "logicalType": "date"}
UUID = {"type": "string", "logicalType": "uuid"}

METADADOS: list[dict[str, Any]] = [
    {"name": "op", "type": "string", "doc": "c, u, d ou r (envelope do Debezium)."},
    {"name": "lsn", "type": "long", "doc": "source.lsn: desempata a ordem por chave."},
    {"name": "tx_id", "type": ["null", "long"], "default": None, "doc": "source.txId."},
    {"name": "commit_em", "type": TIMESTAMP, "doc": "source.ts_ms (tempo de evento)."},
    {"name": "dia_simulado", "type": DATA, "doc": "Dia simulado do evento."},
    {"name": "origem_topico", "type": "string"},
    {"name": "origem_particao", "type": "int"},
    {"name": "origem_offset", "type": "long"},
    {"name": "contrato_versao", "type": "int", "doc": "Id do schema de origem no registro."},
]

log = Log()


def _converter_tipo(tipo: Any) -> Any:
    """Tipo de captura (Debezium/Connect) → tipo validado."""
    if isinstance(tipo, list):
        return [_converter_tipo(t) for t in tipo]
    if isinstance(tipo, str):
        return tipo
    nome = tipo.get("connect.name")
    if tipo.get("logicalType") == "decimal":
        return {"type": "bytes", "logicalType": "decimal",
                "precision": int(tipo["precision"]), "scale": int(tipo["scale"])}
    if nome == "io.debezium.time.Date":
        return dict(DATA)
    if nome == "io.debezium.time.ZonedTimestamp":
        return dict(TIMESTAMP)
    if nome == "io.debezium.data.Uuid":
        return dict(UUID)
    if tipo.get("type") in ("int", "long", "string", "boolean", "double", "float"):
        return tipo["type"]  # int16 do Connect e afins viram o primitivo
    raise ValueError(f"tipo de captura sem conversão definida: {json.dumps(tipo)}")


def _converter_campo(campo: dict[str, Any]) -> dict[str, Any]:
    novo: dict[str, Any] = {"name": campo["name"], "type": _converter_tipo(campo["type"])}
    # Só a nulidade da origem vira default no validado (evolução BACKWARD); os defaults técnicos
    # do Debezium (epoch, "\u0000") descrevem a coluna NOT NULL e não entram.
    if isinstance(novo["type"], list) and novo["type"][0] == "null":
        novo["default"] = None
    return novo


def _registro_valor(envelope: dict[str, Any]) -> dict[str, Any]:
    antes = next(f for f in envelope["fields"] if f["name"] == "before")
    return next(t for t in antes["type"] if isinstance(t, dict))


def schemas_validos(pasta: Path = c.PASTA) -> dict[str, Any]:
    """`subject → schema` dos 12 contratos validados, gerados dos contratos `cdc`."""
    saida: dict[str, Any] = {}
    for tabela in TABELAS:
        envelope = json.loads(
            (pasta / "cdc" / f"cdc.core.{tabela}-value.avsc").read_text(encoding="utf-8"))
        chave = json.loads(
            (pasta / "cdc" / f"cdc.core.{tabela}-key.avsc").read_text(encoding="utf-8"))
        campos = [_converter_campo(f) for f in _registro_valor(envelope)["fields"]]
        saida[f"valido.core.{tabela}-value"] = {
            "type": "record",
            "name": tabela,
            "namespace": NAMESPACE,
            "doc": f"Linha de core.{tabela} validada pelo job validador.",
            "fields": campos + copy.deepcopy(METADADOS),
        }
        saida[f"valido.core.{tabela}-key"] = {
            "type": "record",
            "name": f"{tabela}_chave",
            "namespace": NAMESPACE,
            "fields": [_converter_campo(f) for f in chave["fields"]],
        }
    return saida


def produtos_csv(v004: Path = V004) -> str:
    """`produto_id,modalidade` da carga fixa de produtos."""
    texto = v004.read_text(encoding="utf-8")
    linhas = re.findall(r"\(\s*(\d+)\s*,\s*'([a-z_]+)'", texto)
    if not linhas:
        raise ValueError(f"nenhum produto encontrado em {v004.name}")
    ordenadas = sorted(linhas, key=lambda linha: int(linha[0]))
    corpo = "".join(f"{pid},{modalidade}\n" for pid, modalidade in ordenadas)
    return "produto_id,modalidade\n" + corpo


def _tipo_sql(tipo: Any) -> str:
    """Tipo Avro do contrato validado → tipo do Flink SQL."""
    if isinstance(tipo, list):
        return _tipo_sql(next(t for t in tipo if t != "null"))
    if isinstance(tipo, dict):
        logico = tipo.get("logicalType")
        if logico == "decimal":
            return f"DECIMAL({tipo['precision']}, {tipo['scale']})"
        if logico == "date":
            return "DATE"
        if logico == "timestamp-millis":
            return "TIMESTAMP(3)"
        return _tipo_sql(tipo["type"])
    return {"long": "BIGINT", "int": "INT", "string": "STRING", "boolean": "BOOLEAN",
            "double": "DOUBLE", "float": "FLOAT"}[tipo]


CABECALHO_ARQUIVAMENTO = """\
-- Job `arquivamento`: todo evento validado em Parquet, por tabela e dia simulado.
-- GERADO por `make contratos-gerar` (flink/contratos.py) a partir de contracts/valido/: não edite.
--
-- Destino `${ARQUIVO_DESTINO}/historico/cdc/<tabela>/data=AAAA-MM-DD/` (o ADLS, container
-- bronze, com OAuth do service principal do Flink; nos testes, `file://` por `ARQUIVO_URI`).
-- Parquet com snappy, arquivos fechados a cada checkpoint (exatamente uma vez) e `_SUCCESS` na
-- partição 2 min depois. As colunas são as do contrato validado mais `sessao_id`, o horário de
-- início do job, para o caminho analítico separar o retrato repetido de cada sessão.
"""


def arquivamento_sql(pasta: Path = c.PASTA) -> str:
    """O script do job `arquivamento`, uma fonte e um sink por tabela."""
    schemas = schemas_validos(pasta)
    partes = [CABECALHO_ARQUIVAMENTO]
    for tabela in TABELAS:
        campos = schemas[f"valido.core.{tabela}-value"]["fields"]
        colunas = [(f["name"], _tipo_sql(f["type"])) for f in campos]
        largura = max(len(n) for n, _ in colunas)
        definicao = ",\n".join(f"  {n.ljust(largura)} {t}" for n, t in colunas)
        nomes = ", ".join(n for n, _ in colunas)
        partes.append(f"""
CREATE TABLE fonte_{tabela} (
{definicao},
  WATERMARK FOR commit_em AS commit_em - INTERVAL '${{watermark.atraso_s}}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'valido.core.{tabela}',
  'properties.bootstrap.servers' = '${{KAFKA_BOOTSTRAP}}',
  'properties.group.id' = 'flink-arquivamento',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'avro-confluent',
  'avro-confluent.url' = '${{REGISTRO_SCHEMAS}}'
);

CREATE TABLE arquivo_{tabela} (
{definicao},
  {"sessao_id".ljust(largura)} STRING,
  {"data".ljust(largura)} STRING
) PARTITIONED BY (data) WITH (
  'connector' = 'filesystem',
  'path' = '${{ARQUIVO_DESTINO}}/historico/cdc/{tabela}',
  'format' = 'parquet',
  'parquet.compression' = 'SNAPPY',
  'sink.partition-commit.trigger' = 'process-time',
  'sink.partition-commit.delay' = '2 min',
  'sink.partition-commit.policy.kind' = 'success-file'
);

INSERT INTO arquivo_{tabela}
SELECT {nomes},
  '${{SESSAO_ID}}' AS sessao_id, CAST(dia_simulado AS STRING) AS data
FROM fonte_{tabela};
""")
    return "".join(partes)


def _escrever_se_mudou(caminho: Path, texto: str) -> bool:
    if caminho.exists() and caminho.read_text(encoding="utf-8") == texto:
        return False
    caminho.parent.mkdir(parents=True, exist_ok=True)
    caminho.write_text(texto, encoding="utf-8", newline="\n")
    return True


def gerar(pasta: Path = c.PASTA, produtos: Path | None = None) -> list[str]:
    """Escreve os contratos validados (e o `produtos.csv`); devolve os arquivos alterados."""
    escritos: list[str] = []
    for subject, schema in schemas_validos(pasta).items():
        destino = c.arquivo(subject, pasta)
        if _escrever_se_mudou(destino, c.canonico(schema)):
            escritos.append(destino.name)
            log.info("contrato_gerado", subject=subject)
    if produtos is not None and _escrever_se_mudou(ARQUIVAMENTO, arquivamento_sql(pasta)):
        escritos.append(ARQUIVAMENTO.name)
        log.info("arquivamento_gerado", arquivo=ARQUIVAMENTO.name)
    if produtos is not None and _escrever_se_mudou(produtos, produtos_csv()):
        escritos.append(produtos.name)
        log.info("produtos_gerado", arquivo=produtos.name)
    return escritos


def conferir(pasta: Path = c.PASTA, produtos: Path = PRODUTOS) -> list[str]:
    """Arquivos que divergem do gerador (vazio = em dia)."""
    divergentes: list[str] = []
    for subject, schema in schemas_validos(pasta).items():
        destino = c.arquivo(subject, pasta)
        if not destino.exists() or destino.read_text(encoding="utf-8") != c.canonico(schema):
            divergentes.append(destino.name)
    if not produtos.exists() or produtos.read_text(encoding="utf-8") != produtos_csv():
        divergentes.append(produtos.name)
    if not ARQUIVAMENTO.exists() or ARQUIVAMENTO.read_text(encoding="utf-8") != arquivamento_sql(
            pasta):
        divergentes.append(ARQUIVAMENTO.name)
    return divergentes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m flink.contratos")
    parser.add_argument("comando", choices=("gerar", "conferir", "produtos"))
    args = parser.parse_args(argv)
    if args.comando == "gerar":
        escritos = gerar(c.PASTA, PRODUTOS)
        log.info("contratos_gerados", alterados=escritos)
        return 0
    if args.comando == "produtos":
        _escrever_se_mudou(PRODUTOS, produtos_csv())
        log.info("produtos_gerado", arquivo=PRODUTOS.name)
        return 0
    divergentes = conferir()
    if divergentes:
        log.erro("contratos_desatualizados", "rode `make contratos-gerar` e revise o diff",
                 arquivos=divergentes)
        return 1
    log.info("contratos_em_dia")
    return 0


if __name__ == "__main__":
    sys.exit(main())
