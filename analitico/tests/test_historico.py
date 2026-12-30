"""Leitura das partições novas do histórico, com um data lake falso em memória."""

from __future__ import annotations

import io
from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from analitico import historico
from analitico.tabelas import TABELAS


class LagoFalso:
    def __init__(self) -> None:
        self.arquivos: dict[str, bytes] = {}
        self.lidos: list[str] = []

    def listar(self, prefixo: str) -> list[str]:
        return sorted(c for c in self.arquivos if c.startswith(prefixo + "/"))

    def ler(self, caminho: str) -> bytes:
        self.lidos.append(caminho)
        return self.arquivos[caminho]

    def particao(self, tabela: str, dia: date, linhas: list[dict] | None = None,
                 confirmada: bool = True, nome: str = "part-0.parquet") -> None:
        pasta = f"{historico.PREFIXO}/{tabela}/data={dia.isoformat()}"
        if linhas is not None:
            self.arquivos[f"{pasta}/{nome}"] = _parquet(tabela, linhas)
        # Arquivo em andamento do Flink: começa com ponto e nunca é lido.
        self.arquivos[f"{pasta}/.part-9.inprogress"] = b"lixo"
        if confirmada:
            self.arquivos[f"{pasta}/_SUCCESS"] = b""


def _parquet(tabela: str, linhas: list[dict]) -> bytes:
    # Colunas extras do arquivo (CPF, metadados de origem) para provar que não entram no estado.
    completas = [{"cpf": "00000000000", "nome": "Fulano", "sessao_id": "s1", "origem_offset": 1,
                  **linha} for linha in linhas]
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(completas), buffer)
    return buffer.getvalue()


def _cal(dia: date, lsn: int = 1) -> dict:
    return {"data_referencia": dia, "fechado_em": datetime(2026, 12, 29), "op": "c", "lsn": lsn,
            "commit_em": datetime(2026, 12, 29, 10, 0, lsn), "dia_simulado": dia}


def _cli(cliente_id: int, dia: date, op: str = "c") -> dict:
    return {"cliente_id": cliente_id, "data_nascimento": date(1980, 1, 1), "uf": "SP",
            "municipio": "X", "renda_mensal": Decimal("1000.00"), "score_bureau": 500,
            "criado_em": datetime(2025, 1, 1), "atualizado_em": datetime(2025, 1, 1), "op": op,
            "lsn": cliente_id, "commit_em": datetime(2026, 12, 29, 10, 0, cliente_id),
            "dia_simulado": dia}


D = [date(2026, 1, 1 + i) for i in range(6)]


def test_lista_so_particoes_novas_e_confirmadas():
    lago = LagoFalso()
    for dia in D[:4]:
        lago.particao("calendario_operacional", dia, [_cal(dia)])
    lago.particao("cliente", D[1], [_cli(1, D[1])])
    plano = historico.planejar(lago, depois_de=D[0])
    assert plano.dias == D[1:4]
    assert plano.ultimo_dia == D[3]
    assert plano.arquivos["cliente"] == [f"historico/cdc/cliente/data={D[1]}/part-0.parquet"]
    assert len(plano.arquivos["calendario_operacional"]) == 3
    assert all(not a.rsplit("/", 1)[-1].startswith((".", "_"))
               for arquivos in plano.arquivos.values() for a in arquivos)


def test_sem_success_para_no_primeiro_buraco_em_qualquer_tabela():
    lago = LagoFalso()
    for dia in D:
        lago.particao("calendario_operacional", dia, [_cal(dia)])
    lago.particao("parcela", D[2], [], confirmada=False)  # ainda sendo gravada
    lago.particao("cliente", D[4], [_cli(1, D[4])])
    plano = historico.planejar(lago, depois_de=None)
    assert plano.dias == D[:2]
    assert plano.parado_em == D[2]
    assert plano.arquivos["cliente"] == []


def test_dia_sem_fechamento_no_calendario_para_a_leitura():
    lago = LagoFalso()
    for dia in (D[0], D[1], D[3]):
        lago.particao("calendario_operacional", dia, [_cal(dia)])
    lago.particao("proposta", D[2], [])
    plano = historico.planejar(lago, depois_de=None)
    assert plano.dias == D[:2]
    assert plano.parado_em == D[2]


def test_nada_novo():
    lago = LagoFalso()
    lago.particao("calendario_operacional", D[0], [_cal(D[0])])
    plano = historico.planejar(lago, depois_de=D[0])
    assert plano.dias == [] and plano.ultimo_dia is None
    assert all(v == [] for v in plano.arquivos.values())


def test_le_parquet_para_dataframe_sem_dados_pessoais(spark):
    lago = LagoFalso()
    lago.particao("calendario_operacional", D[0], [_cal(D[0])])
    lago.particao("cliente", D[0], [_cli(1, D[0]), _cli(2, D[0], op="d")], nome="a.parquet")
    lago.particao("cliente", D[0], [_cli(3, D[0])], nome="b.parquet")
    plano = historico.planejar(lago, depois_de=None)
    tabelas = historico.ler(spark, lago, plano)
    assert set(tabelas) == set(TABELAS)
    cliente = tabelas["cliente"]
    assert "cpf" not in cliente.columns and "nome" not in cliente.columns
    assert "sessao_id" not in cliente.columns
    assert set(cliente.columns) == {*TABELAS["cliente"].nomes, "commit_em", "lsn",
                                    "dia_simulado", "op"}
    assert sorted((r.cliente_id, r.op) for r in cliente.collect()) == [(1, "c"), (2, "d"),
                                                                       (3, "c")]
    assert dict(cliente.dtypes)["renda_mensal"] == "decimal(12,2)"
    assert tabelas["parcela"].count() == 0
    assert set(tabelas["parcela"].columns) >= set(TABELAS["parcela"].nomes)


@pytest.mark.parametrize("caminho", ["historico/cdc/cliente/data=2026-01-0x/part.parquet",
                                     "historico/cdc/cliente/part.parquet"])
def test_caminho_fora_do_padrao_e_ignorado(caminho):
    assert historico.dia_da_particao(caminho) is None
