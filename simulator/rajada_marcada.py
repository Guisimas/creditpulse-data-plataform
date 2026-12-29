"""Rajada marcada: grava na hora uma rajada de propostas e imprime o que esperar do alerta.

Uso: python -m simulator.rajada_marcada [--tipo cpf|dispositivo] [--saida ARQUIVO]

As rajadas do simulador têm dia sorteado; os testes dos alertas e o de queda do Flink precisam de
uma no momento certo. Este comando grava, numa transação só, o número de propostas que atinge o
limite da regra (`flink/config/regras.toml`), todas do mesmo cliente (`cpf`) ou do mesmo aparelho
com clientes diferentes (`dispositivo`).

- Os instantes simulados começam logo depois do maior `criado_em` já gravado, para não chegarem
  atrasados ao job, e cabem numa única janela da regra.
- Só usa clientes que já tinham proposta antes do dia corrente e só grava propostas recusadas: não
  cria cliente nem contrato. O plano do dia do simulador depende só desses dois, então continua
  igual, e uma retomada no meio do dia não pula nem repete operação.

Funciona com o simulador ligado ou parado, mas o alerta só sai quando o tempo simulado avança.
Saída JSON em `stdout` (nunca com o CPF); códigos: 0 sucesso, 1 falha, 2 pré-condição (nada foi
gravado).
"""

from __future__ import annotations

import argparse
import json
import sys
import tomllib
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg

from simulator.ao_vivo import aplicar_proposta
from simulator.dominio.propostas import ClienteExistente, PlanoProposta, inicio_do_dia
from simulator.historico import produtos
from simulator.log_json import Log
from simulator.pagamento_marcado import PreCondicao, dia_corrente

REGRAS = Path(__file__).resolve().parents[1] / "flink" / "config" / "regras.toml"
TIPOS = ("cpf", "dispositivo")
MODALIDADE = "pessoal"

log = Log()


def regra_velocity(caminho: Path = REGRAS) -> dict[str, int]:
    return tomllib.loads(caminho.read_text(encoding="utf-8"))["velocity"]


def momentos(base: datetime, regra: dict[str, int]) -> list[datetime]:
    """`limite` instantes depois de `base`, em metade do espaço que sempre cabe numa janela.

    As janelas começam a cada `passo_minutos`; só cabem com certeza numa mesma janela as propostas
    espalhadas por menos de `janela - passo`.
    """
    largura = timedelta(minutes=regra["janela_minutos"] - regra["passo_minutos"]) / 2
    passo = largura / max(regra["limite"] - 1, 1)
    return [base + timedelta(seconds=1) + passo * i for i in range(regra["limite"])]


def _clientes(conn: psycopg.Connection, inicio_dia: datetime, base: datetime, quantos: int
              ) -> list[ClienteExistente]:
    """Clientes já conhecidos antes do dia corrente e sem proposta no último dia simulado."""
    linhas = conn.execute(
        "SELECT c.cliente_id, c.uf, c.score_bureau FROM core.cliente c "
        "WHERE EXISTS (SELECT 1 FROM core.proposta p WHERE p.cliente_id = c.cliente_id "
        "              AND p.criado_em < %s) "
        "AND NOT EXISTS (SELECT 1 FROM core.proposta p WHERE p.cliente_id = c.cliente_id "
        "                AND p.criado_em >= %s) "
        "ORDER BY c.cliente_id LIMIT %s",
        (inicio_dia, base - timedelta(days=1), quantos),
    ).fetchall()
    if len(linhas) < quantos:
        raise PreCondicao(f"só {len(linhas)} clientes disponíveis; preciso de {quantos}")
    return [ClienteExistente(*linha) for linha in linhas]


def gravar(conn: psycopg.Connection, tipo: str, regra: dict[str, int]) -> dict[str, Any]:
    """Grava a rajada, sem commit; devolve a entidade e a janela."""
    (maior,) = conn.execute("SELECT max(criado_em) FROM core.proposta").fetchone()
    if maior is None:
        raise PreCondicao("não há propostas: rode `make seed` antes")
    inicio_dia = inicio_do_dia(dia_corrente(conn))
    base = max(maior, inicio_dia)
    instantes = momentos(base, regra)
    n = len(instantes)
    clientes = _clientes(conn, inicio_dia, base, 1 if tipo == "cpf" else n)
    aparelho = uuid.uuid4()
    produto_id = produtos(conn)
    for i, momento in enumerate(instantes):
        aplicar_proposta(conn, PlanoProposta(
            cliente=clientes[0] if tipo == "cpf" else clientes[i], cliente_novo=False,
            modalidade=MODALIDADE, dispositivo_id=uuid.uuid4() if tipo == "cpf" else aparelho,
            canal="app", valor_solicitado=Decimal("1000.00"), prazo_meses=12, criado_em=momento,
            status="recusada", motivo_recusa="suspeita_fraude",
            decidido_em=momento + timedelta(seconds=30), taxa_juros_mensal=None), produto_id)
    return {"tipo": tipo, "propostas": n,
            "entidade_id": str(clientes[0].cliente_id if tipo == "cpf" else aparelho),
            "inicio": instantes[0].astimezone(UTC).isoformat(),
            "fim": instantes[-1].astimezone(UTC).isoformat()}


def executar(dsn: str, tipo: str) -> dict[str, Any]:
    regra = regra_velocity()
    with psycopg.connect(dsn) as conn:
        gravada = gravar(conn, tipo, regra)
        conn.commit()
        commit_em = datetime.now(UTC)
    resultado = {**gravada, "commit_em": commit_em.isoformat(timespec="milliseconds")}
    log.info("rajada_marcada", **resultado)
    return resultado


def main(argv: list[str] | None = None) -> int:
    from db.conexao import PreCondicao as SemEnv
    from db.conexao import dsn_simulador

    parser = argparse.ArgumentParser(prog="python -m simulator.rajada_marcada")
    parser.add_argument("--tipo", choices=TIPOS, default="cpf")
    parser.add_argument("--saida", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.saida and args.saida.exists():
            raise PreCondicao(f"{args.saida} já existe; escolha outro nome em SAIDA")
        resultado = executar(dsn_simulador(), args.tipo)
    except (PreCondicao, SemEnv) as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except psycopg.Error as erro:
        log.erro("falha", f"{type(erro).__name__}: {erro}"[:300])
        return 1
    texto = json.dumps(resultado, ensure_ascii=False, indent=2)
    print(texto)
    if args.saida:
        args.saida.parent.mkdir(parents=True, exist_ok=True)
        args.saida.write_text(texto + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
