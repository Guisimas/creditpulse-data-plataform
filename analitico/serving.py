"""Escrita das tabelas diárias no `serving` e registro de cada execução da carga.

Numa transação só: cada tabela recebe as linhas numa tabela temporária (`_stg_<tabela>`, sem
`CREATE` no schema) por `COPY`, e depois `INSERT ... ON CONFLICT DO UPDATE ... WHERE ... IS
DISTINCT FROM`. Uma linha sem valor novo não é tocada, e o horário dela (`calculado_em`,
`escorado_em`) fica como estava. As notas da data de referência que não vieram na carga são
apagadas: a troca de versão do modelo substitui o dia inteiro. Na safra e no roll rate, cada grupo
recalculado (safra e modalidade até o maior MOB; mês e modalidade) é substituído por inteiro: uma
linha que deixou de existir é apagada, e a soma de cada origem do roll rate continua 100. Por
último, o registro da execução passa a `concluida`. Um erro no meio desfaz tudo.

O registro (`serving.carga_diaria`) tem um escritor só, o job: `em_andamento` numa transação própria
no início, `concluida` junto com os dados, `falhou` com o motivo nas falhas tratadas. Uma execução
`em_andamento` há mais de 60 min morreu (prazo esgotado ou processo derrubado) e é marcada como
`falhou` pela execução seguinte, antes de começar.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import psycopg
from psycopg import sql

PRAZO_INTERROMPIDA_MIN = 60
MOTIVO_INTERROMPIDA = "execução interrompida"
_TAMANHO_MOTIVO = 500


@dataclass(frozen=True)
class TabelaDiaria:
    nome: str
    chave: tuple[str, ...]
    valores: tuple[str, ...]
    horario: str
    # O recálculo cobre por inteiro cada grupo destas colunas que veio na carga: uma linha do grupo
    # que não veio deixou de existir e é apagada.
    escopo: tuple[str, ...] = ()
    # Na safra, só até o maior MOB recalculado do grupo (repetir um dia antigo não apaga os
    # MOBs seguintes).
    ate: str | None = None

    @property
    def colunas(self) -> tuple[str, ...]:
        return (*self.chave, *self.valores, self.horario)


TABELAS_DIARIAS = {
    t.nome: t
    for t in (
        TabelaDiaria("pd_contrato", ("contrato_id", "data_referencia"),
                     ("pd", "faixa_risco", "versao_modelo"), "escorado_em"),
        TabelaDiaria("safra_mensal", ("safra", "modalidade", "mob"),
                     ("qtd_contratos", "saldo_inicial", "over30_pct", "over60_pct", "over90_pct"),
                     "calculado_em", escopo=("safra", "modalidade"), ate="mob"),
        TabelaDiaria("roll_rate_mensal",
                     ("mes_referencia", "modalidade", "faixa_origem", "faixa_destino"),
                     ("qtd_contratos", "saldo", "pct"), "calculado_em",
                     escopo=("mes_referencia", "modalidade")),
    )
}


@dataclass(frozen=True)
class Concluida:
    """A execução concluída de data de referência mais recente, e o último dia simulado já lido
    por qualquer execução concluída (o ponto de partida da leitura seguinte)."""

    execucao_id: str
    data_referencia: date
    dia_simulado_fim: date | None
    versao_modelo: str | None
    ultimo_dia_lido: date | None = None


def conectar(host: str, banco: str, usuario: str, senha: str, porta: int = 5432,
             sslmode: str = "require") -> psycopg.Connection:
    return psycopg.connect(host=host, port=porta, dbname=banco, user=usuario, password=senha,
                           sslmode=sslmode, connect_timeout=30,
                           application_name="creditpulse-analitico")


def limpar_motivo(motivo: str) -> str:
    """Sem sequência de 11 dígitos (CPF) e com tamanho limitado."""
    texto = re.sub(r"\d{11,}", "<omitido>", " ".join(str(motivo).split()))
    return texto[:_TAMANHO_MOTIVO] or "falha sem mensagem"


def iniciar(conn: psycopg.Connection, execucao_id: str) -> datetime:
    """Marca as execuções interrompidas e registra esta como `em_andamento`; devolve o início."""
    with conn.transaction():
        conn.execute(
            "UPDATE serving.carga_diaria SET status = 'falhou', motivo = %s "
            "WHERE status = 'em_andamento' AND iniciada_em < now() - make_interval(mins => %s)",
            (MOTIVO_INTERROMPIDA, PRAZO_INTERROMPIDA_MIN),
        )
        (iniciada_em,) = conn.execute(
            "INSERT INTO serving.carga_diaria (execucao_id, dia_real, status, iniciada_em) "
            "VALUES (%s, (now() AT TIME ZONE 'America/Sao_Paulo')::DATE, 'em_andamento', now()) "
            "RETURNING iniciada_em",
            (execucao_id,),
        ).fetchone()
    return iniciada_em


def ultima_concluida(conn: psycopg.Connection) -> Concluida | None:
    # Pela data de referência, e não pela conclusão: repetir um dia antigo não volta o ponto de
    # partida nem a data que a carga sem dia novo mantém.
    linha = conn.execute(
        "SELECT execucao_id, data_referencia, dia_simulado_fim, versao_modelo, "
        "(SELECT max(dia_simulado_fim) FROM serving.carga_diaria WHERE status = 'concluida') "
        "FROM serving.carga_diaria WHERE status = 'concluida' "
        "ORDER BY data_referencia DESC, concluida_em DESC LIMIT 1").fetchone()
    conn.commit()
    return Concluida(*linha) if linha else None


def registrar_falha(conn: psycopg.Connection, execucao_id: str, motivo: str) -> None:
    conn.rollback()
    with conn.transaction():
        conn.execute(
            "UPDATE serving.carga_diaria SET status = 'falhou', motivo = %s "
            "WHERE execucao_id = %s AND status = 'em_andamento'",
            (limpar_motivo(motivo), execucao_id),
        )


def _copiar(conn: psycopg.Connection, tabela: TabelaDiaria, linhas: Iterable[Sequence[Any]],
            horario: datetime) -> int:
    stg = sql.Identifier(f"_stg_{tabela.nome}")
    conn.execute(sql.SQL("CREATE TEMP TABLE {} (LIKE serving.{}) ON COMMIT DROP").format(
        stg, sql.Identifier(tabela.nome)))
    colunas = sql.SQL(", ").join(map(sql.Identifier, tabela.colunas))
    total = 0
    with conn.cursor().copy(sql.SQL("COPY {} ({}) FROM STDIN").format(stg, colunas)) as copia:
        for linha in linhas:
            copia.write_row((*linha, horario))
            total += 1
    return total


def _mesclar(conn: psycopg.Connection, tabela: TabelaDiaria) -> tuple[int, int]:
    destino = sql.Identifier("serving", tabela.nome)
    stg = sql.Identifier(f"_stg_{tabela.nome}")
    chave = sql.SQL(", ").join(map(sql.Identifier, tabela.chave))
    valores = [sql.Identifier(c) for c in (*tabela.valores, tabela.horario)]
    atualizar = sql.SQL(", ").join(sql.SQL("{c} = EXCLUDED.{c}").format(c=c) for c in valores)
    atuais = sql.SQL(", ").join(sql.SQL("{}.{}").format(sql.Identifier(tabela.nome),
                                                        sql.Identifier(c))
                                for c in tabela.valores)
    novos = sql.SQL(", ").join(sql.SQL("EXCLUDED.{}").format(sql.Identifier(c))
                               for c in tabela.valores)
    comando = sql.SQL(
        "INSERT INTO {destino} AS {alias} SELECT * FROM {stg} ON CONFLICT ({chave}) "
        "DO UPDATE SET {atualizar} WHERE ({atuais}) IS DISTINCT FROM ({novos}) "
        "RETURNING (xmax = 0)"
    ).format(destino=destino, alias=sql.Identifier(tabela.nome), stg=stg, chave=chave,
             atualizar=atualizar, atuais=atuais, novos=novos)
    marcas = [inserida for (inserida,) in conn.execute(comando).fetchall()]
    inseridas = sum(1 for m in marcas if m)
    return inseridas, len(marcas) - inseridas


def _apagar_notas_ausentes(conn: psycopg.Connection, data_referencia: date) -> int:
    return conn.execute(
        "DELETE FROM serving.pd_contrato AS p WHERE p.data_referencia = %s AND NOT EXISTS ("
        "  SELECT 1 FROM _stg_pd_contrato AS s"
        "  WHERE s.contrato_id = p.contrato_id AND s.data_referencia = p.data_referencia)",
        (data_referencia,),
    ).rowcount


def _apagar_ausentes_do_escopo(conn: psycopg.Connection, tabela: TabelaDiaria) -> int:
    def iguais(colunas: Sequence[str], a: str, b: str) -> sql.Composable:
        return sql.SQL(" AND ").join(
            sql.SQL("{}.{} = {}.{}").format(sql.Identifier(a), sql.Identifier(c),
                                            sql.Identifier(b), sql.Identifier(c))
            for c in colunas)

    limite = sql.SQL(" AND s.{c} >= d.{c}").format(c=sql.Identifier(tabela.ate)) \
        if tabela.ate else sql.SQL("")
    return conn.execute(sql.SQL(
        "DELETE FROM {destino} AS d WHERE EXISTS (SELECT 1 FROM {stg} AS s WHERE {escopo}{limite})"
        " AND NOT EXISTS (SELECT 1 FROM {stg} AS s WHERE {chave})"
    ).format(destino=sql.Identifier("serving", tabela.nome),
             stg=sql.Identifier(f"_stg_{tabela.nome}"), escopo=iguais(tabela.escopo, "s", "d"),
             limite=limite, chave=iguais(tabela.chave, "s", "d"))).rowcount


def gravar(
    conn: psycopg.Connection,
    execucao_id: str,
    iniciada_em: datetime,
    linhas: Mapping[str, Iterable[Sequence[Any]]],
    data_referencia: date,
    versao_modelo: str | None,
    dias: tuple[date, date] | None,
) -> dict[str, dict[str, int]]:
    """Grava as tabelas de `linhas` (só as presentes) e conclui a execução, numa transação.

    Cada linha vem na ordem das colunas da tabela, sem o horário: as linhas novas e as alteradas
    recebem `iniciada_em`. `dias` é o intervalo de dias simulados processados (ou `None`).
    """
    contagens: dict[str, dict[str, int]] = {}
    with conn.transaction():
        for nome, dados in linhas.items():
            tabela = TABELAS_DIARIAS[nome]
            total = _copiar(conn, tabela, dados, iniciada_em)
            inseridas, atualizadas = _mesclar(conn, tabela)
            apagadas = (_apagar_notas_ausentes(conn, data_referencia) if nome == "pd_contrato"
                        else _apagar_ausentes_do_escopo(conn, tabela))
            contagens[nome] = {"inseridas": inseridas, "atualizadas": atualizadas,
                               "intactas": total - inseridas - atualizadas, "apagadas": apagadas}
        concluiu = conn.execute(
            "UPDATE serving.carga_diaria SET status = 'concluida', "
            "concluida_em = greatest(clock_timestamp(), iniciada_em), data_referencia = %s, "
            "versao_modelo = %s, dia_simulado_inicio = %s, dia_simulado_fim = %s, contagens = %s "
            "WHERE execucao_id = %s AND status = 'em_andamento'",
            (data_referencia, versao_modelo, dias[0] if dias else None,
             dias[1] if dias else None, json.dumps(contagens), execucao_id),
        ).rowcount
        if concluiu != 1:
            raise RuntimeError(f"execução {execucao_id} não está em andamento")
    return contagens
