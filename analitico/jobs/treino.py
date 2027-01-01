"""Job `creditpulse-treino-pd`: retratos do estado → base × candidato → registro, se vencer.

Modos (`--modo`):
- `planejar` (padrão): mostra as datas de observação, a divisão em treino e teste e os retratos
  por data, sem treinar;
- `treinar`: treina os dois modelos, registra os runs no experimento e, se o candidato vencer,
  registra a versão no Unity Catalog com assinatura e move o alias `em_uso` para ela.

O treino lê o histórico inteiro do data lake para um estado Delta só dele
(`workspace.creditpulse_treino`), recriado a cada execução. Assim roda antes da primeira carga da
sessão, que só grava com um modelo em uso, e não toca no estado da carga. Não precisa do firewall
do Postgres.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date
from typing import Any

from analitico import escoragem, features, modelo
from analitico.config import Config
from analitico.config import ler as ler_config
from analitico.estado import Estado
from analitico.historico import ClienteLago
from analitico.jobs.carga import lago_do_workspace, ler_novas
from analitico.log_json import Log
from analitico.tabelas import TABELAS

CATALOGO_TREINO = "workspace.creditpulse_treino"
EXPERIMENTO = "/Shared/creditpulse/pd_contrato"
MODOS = ("planejar", "treinar")

log = Log()


def garantir_schema_do_modelo(spark: Any, nome: str = escoragem.NOME_MODELO) -> None:
    """Cria o schema onde o modelo é registrado: num workspace novo, só a carga o criaria."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {nome.rpartition('.')[0]}")


def preparar_estado(spark: Any, lago: ClienteLago, estado: Estado) -> dict[str, Any]:
    """Recria o estado do treino com todas as partições confirmadas do data lake."""
    estado.recriar()
    ler_novas(spark, lago, estado, None)
    return {t: estado.ler(t) for t in TABELAS}


def datas(estado: dict[str, Any], cfg: Config) -> tuple[list[date], date]:
    from pyspark.sql import functions as F

    calendario = estado["calendario_operacional"]
    primeiro, ultimo = calendario.agg(F.min("data_referencia"),
                                      F.max("data_referencia")).first()
    if ultimo is None:
        raise modelo.TreinoImpossivel("nenhum dia confirmado no data lake: rode o simulador antes")
    return features.datas_observacao(primeiro, ultimo, cfg.horizonte_meses), ultimo


def montar_retratos(estado: dict[str, Any], cfg: Config) -> Any:
    observacoes, ultimo = datas(estado, cfg)
    if not observacoes:
        raise modelo.TreinoImpossivel(
            f"sessão ao vivo curta: nenhum fim de mês com {cfg.horizonte_meses} meses completos "
            f"até {ultimo.isoformat()}")
    return features.retratos(estado, observacoes, ultimo, cfg.horizonte_meses,
                             cfg.dias_baixa_prejuizo).toPandas()


def planejar(retratos: Any, cfg: Config) -> dict[str, Any]:
    divisao = modelo.dividir(retratos, cfg.fracao_datas_treino)
    por_data = retratos.groupby("data_observacao")["rotulo"].agg(["count", "mean"])
    plano = {
        "datas_treino": [d.isoformat() for d in divisao.datas_treino],
        "datas_teste": [d.isoformat() for d in divisao.datas_teste],
        "retratos": {modelo._dia(d).isoformat(): int(n) for d, n in por_data["count"].items()},
        "taxa_evento": {modelo._dia(d).isoformat(): round(float(t), 4)
                        for d, t in por_data["mean"].items()},
    }
    log.info("treino_plano", **plano)
    return plano


def registrar_versao(resultado: modelo.Resultado, mlflow: Any, run_id: str,
                     nome: str = escoragem.NOME_MODELO) -> str:
    """Registra o candidato com assinatura e move o alias `em_uso`; devolve `versao_modelo`."""
    from mlflow.models import infer_signature

    exemplo = resultado.divisao.treino[modelo.COLUNAS].head(200)
    assinatura = infer_signature(
        exemplo, resultado.candidato.modelo.predict_proba(exemplo)[:, 1])
    with mlflow.start_run(run_id=run_id):
        info = mlflow.sklearn.log_model(resultado.candidato.modelo, name="modelo",
                                        signature=assinatura, input_example=exemplo.head(5),
                                        registered_model_name=nome)
    versao = info.registered_model_version
    mlflow.MlflowClient().set_registered_model_alias(nome, escoragem.ALIAS, versao)
    return escoragem.versao_modelo(nome, versao)


def treinar(retratos: Any, cfg: Config, mlflow: Any,
            experimento: str = EXPERIMENTO) -> dict[str, Any]:
    resultado = modelo.treinar(retratos, cfg.fracao_datas_treino, cfg.semente)
    ids = modelo.registrar_runs(resultado, mlflow, experimento)
    versao = registrar_versao(resultado, mlflow, ids[modelo.CANDIDATO]) \
        if resultado.promover else None
    saida = {"auc_base": round(resultado.base.metricas["auc_teste"], 6),
             "auc_candidato": round(resultado.candidato.metricas["auc_teste"], 6),
             "promovido": resultado.promover, "versao": versao}
    log.info("treino_resultado", **saida)
    return saida


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="creditpulse-treino")
    parser.add_argument("--execucao", required=True)
    parser.add_argument("--modo", choices=MODOS, default="planejar")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)

    import mlflow
    from databricks.sdk.runtime import dbutils
    from pyspark.sql import SparkSession

    from analitico.estado import EstadoDelta

    spark = SparkSession.builder.getOrCreate()
    cfg = ler_config()
    log.info("treino_inicio", execucao_id=args.execucao, modo=args.modo)
    garantir_schema_do_modelo(spark)
    estado = preparar_estado(spark, lago_do_workspace(dbutils),
                             EstadoDelta(spark, CATALOGO_TREINO))
    retratos = montar_retratos(estado, cfg)
    if args.modo == "planejar":
        planejar(retratos, cfg)
        return 0
    mlflow.set_registry_uri("databricks-uc")
    treinar(retratos, cfg, mlflow)
    return 0


if __name__ == "__main__":
    sys.exit(main())
