"""Job `creditpulse-carga-diaria`: histórico novo → estado → safra, roll rate e PD → serving.

Passos:
1. registra a execução como `em_andamento` em `serving.carga_diaria`;
2. carrega o modelo do alias `em_uso` (sem ele, falha antes de gravar qualquer tabela);
3. lê as partições confirmadas depois do último dia processado e aplica no estado (sem nenhuma
   carga concluída no `serving`, sessão nova: recria o estado e lê tudo);
4. calcula as três tabelas na data de referência (o último dia fechado do calendário) e grava
   tudo, com a conclusão da execução, numa transação só.

Sem dia novo, conclui sem mudar linha. Com `--forcar-data-referencia`, não lê partição nova e
recalcula aquele dia (repetir o mesmo dia não muda nenhuma linha). Qualquer erro marca a execução
como `falhou`, com o motivo sem dados pessoais, e o job termina com erro.
"""

from __future__ import annotations

import argparse
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any
from zoneinfo import ZoneInfo

from analitico import escoragem, features, historico, roll_rate, safra, serving
from analitico.config import Config
from analitico.config import ler as ler_config
from analitico.estado import Estado
from analitico.log_json import Log
from analitico.tabelas import TABELAS

ESCOPO = "creditpulse"
BRASILIA = ZoneInfo("America/Sao_Paulo")

log = Log()


@dataclass(frozen=True)
class Dependencias:
    spark: Any
    lago: historico.ClienteLago
    estado: Estado
    conn: Any
    registro: escoragem.Registro
    config: Config


def _linhas(df: Any, colunas: Sequence[str]) -> list[tuple]:
    return [tuple(linha[c] for c in colunas) for linha in df.collect()]


def ler_novas(spark: Any, lago: historico.ClienteLago, estado: Estado,
              depois_de: date | None) -> tuple[date, date] | None:
    """Aplica no estado as partições confirmadas depois de `depois_de`; devolve os dias lidos."""
    plano = historico.planejar(lago, depois_de)
    if plano.parado_em:
        log.aviso("particao_pendente", dia=plano.parado_em.isoformat())
    if not plano.dias:
        log.info("sem_dia_novo",
                 ultimo_dia_processado=depois_de.isoformat() if depois_de else None)
        return None
    inicio = time.monotonic()
    novas = historico.ler(spark, lago, plano)
    for tabela in TABELAS:
        log.info("particoes_lidas", tabela=tabela, dias=len(plano.dias),
                 arquivos=len(plano.arquivos[tabela]),
                 duracao_s=round(time.monotonic() - inicio, 1))
        contagens = estado.aplicar(tabela, novas[tabela])
        log.info("estado_atualizado", tabela=tabela, **contagens)
    return plano.dias[0], plano.dias[-1]


def calcular(dep: Dependencias, em_uso: escoragem.ModeloEmUso,
             data_ref: date) -> dict[str, list[tuple]]:
    estado = {t: dep.estado.ler(t) for t in TABELAS}
    cfg = dep.config
    curva = safra.calcular(estado["contrato"], estado["parcela"], data_ref,
                           min_contratos=cfg.min_contratos_safra)
    rolagem = roll_rate.calcular(estado["contrato"], estado["parcela"], data_ref,
                                 dias_baixa=cfg.dias_baixa_prejuizo)
    para_escorar = features.para_escorar(estado, data_ref, cfg.dias_baixa_prejuizo).toPandas()
    notas = escoragem.escorar(para_escorar, em_uso, cfg.cortes_risco, data_ref)
    log.info("escoragem", data_referencia=data_ref.isoformat(),
             versao_modelo=em_uso.versao_modelo, **escoragem.resumo(notas))
    return {"pd_contrato": notas, "safra_mensal": _linhas(curva, safra.COLUNAS),
            "roll_rate_mensal": _linhas(rolagem, roll_rate.COLUNAS)}


def executar(dep: Dependencias, execucao_id: str, forcar: date | None = None) -> dict[str, Any]:
    inicio = time.monotonic()
    iniciada_em = serving.iniciar(dep.conn, execucao_id)
    anterior = serving.ultima_concluida(dep.conn)
    ultimo = (anterior.ultimo_dia_lido or anterior.data_referencia) if anterior else None
    log.info("carga_inicio", execucao_id=execucao_id,
             dia_real=iniciada_em.astimezone(BRASILIA).date().isoformat(),
             ultimo_dia_processado=ultimo.isoformat() if ultimo else None)
    try:
        em_uso = dep.registro.carregar()
        if anterior is None and forcar is not None:
            raise ValueError("nenhuma carga concluída nesta sessão: rode a carga normal antes de "
                             "repetir um dia")
        if anterior is None:
            # Serving sem carga concluída: sessão nova. O estado Delta pode ter sobrado de uma
            # sessão anterior (contratos de outro banco, calendário com dias que esta sessão
            # não tem): recomeça do zero e lê todas as partições.
            dep.estado.recriar()
            log.info("estado_recriado", execucao_id=execucao_id)
        if forcar is not None:
            dias = None
            fechado = escoragem.data_referencia(dep.estado.ler("calendario_operacional"))
            if fechado is None or forcar > fechado:
                raise ValueError(f"data {forcar.isoformat()} depois do último dia fechado no "
                                 f"estado ({fechado})")
            data_ref = forcar
        else:
            dias = ler_novas(dep.spark, dep.lago, dep.estado, ultimo)
            data_ref = escoragem.data_referencia(dep.estado.ler("calendario_operacional"))
            if data_ref is None:
                raise ValueError("estado vazio: nenhum dia fechado no histórico")
        if dias is None and forcar is None and anterior is not None:
            linhas: dict[str, list[tuple]] = {}
            data_ref, versao = anterior.data_referencia, anterior.versao_modelo
        else:
            linhas, versao = calcular(dep, em_uso, data_ref), em_uso.versao_modelo
        contagens = serving.gravar(dep.conn, execucao_id, iniciada_em, linhas, data_ref, versao,
                                   dias)
    except BaseException as erro:
        motivo = f"{type(erro).__name__}: {erro}"
        serving.registrar_falha(dep.conn, execucao_id, motivo)
        log.erro("carga_fim", serving.limpar_motivo(motivo), execucao_id=execucao_id,
                 status="falhou", duracao_s=round(time.monotonic() - inicio, 1))
        raise
    for tabela, numeros in contagens.items():
        log.info("serving_gravado", tabela=tabela, **numeros)
    log.info("carga_fim", execucao_id=execucao_id, status="concluida",
             duracao_s=round(time.monotonic() - inicio, 1), data_referencia=data_ref.isoformat())
    return {"data_referencia": data_ref, "dias": dias, "contagens": contagens,
            "versao_modelo": versao}


def _segredo(dbutils: Any, chave: str) -> str:
    return dbutils.secrets.get(scope=ESCOPO, key=chave)


def lago_do_workspace(dbutils: Any) -> historico.ClienteAdls:
    """O data lake com a credencial de leitura do secret scope."""
    return historico.ClienteAdls(*(_segredo(dbutils, c) for c in (
        "adls_conta", "adls_tenant", "adls_cliente", "adls_segredo")))


def dependencias_do_workspace() -> Dependencias:
    """Spark, segredos e clientes do ambiente serverless."""
    from databricks.sdk.runtime import dbutils
    from pyspark.sql import SparkSession

    from analitico.estado import EstadoDelta

    spark = SparkSession.builder.getOrCreate()
    lago = lago_do_workspace(dbutils)
    conn = serving.conectar(*(_segredo(dbutils, c) for c in ("pg_host", "pg_banco", "pg_usuario",
                                                             "pg_senha")))
    return Dependencias(spark, lago, EstadoDelta(spark), conn, escoragem.RegistroMlflow(),
                        ler_config())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="creditpulse-carga")
    parser.add_argument("--execucao", required=True)
    parser.add_argument("--forcar-data-referencia", default="")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    forcar = date.fromisoformat(args.forcar_data_referencia) \
        if args.forcar_data_referencia.strip() else None
    dep = dependencias_do_workspace()
    try:
        executar(dep, args.execucao, forcar)
    finally:
        dep.conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
