"""Tópicos como código: carregamento de `connect/topicos.toml` e plano de criação/correção."""

from __future__ import annotations

from pathlib import Path

import pytest

from connect import topicos
from connect.topicos import Existente, Topico, carregar, planejar

DIA_MS = 24 * 3600 * 1000

ESPERADOS = {
    "cdc.core.cliente": (3, 7),
    "cdc.core.proposta": (3, 7),
    "cdc.core.contrato": (3, 7),
    "cdc.core.parcela": (3, 7),
    "cdc.core.pagamento": (3, 7),
    "cdc.core.calendario_operacional": (1, 7),
    "credito.contrato.faixa_atraso.v1": (3, 7),
    "credito.alerta.v1": (3, 7),
    "dlq.cdc": (1, 30),
    "dlq.dominio": (1, 30),
    "cdc.monitoramento.sonda_latencia": (1, 1),
    "__debezium-heartbeat.cdc": (1, 1),
    # Fase 3
    "valido.core.cliente": (3, 7),
    "valido.core.proposta": (3, 7),
    "valido.core.contrato": (3, 7),
    "valido.core.parcela": (3, 7),
    "valido.core.pagamento": (3, 7),
    "valido.core.calendario_operacional": (1, 7),
    "interno.posicao_contrato": (3, 7),
}


def test_toml_tem_os_dezenove_topicos_das_fases_2_e_3():
    lista = carregar()
    assert {t.nome: (t.particoes, t.retencao_ms // DIA_MS) for t in lista} == ESPERADOS
    compactados = {t.nome for t in lista if t.cleanup_policy == "compact"}
    assert compactados == {"interno.posicao_contrato"}
    assert all(t.cleanup_policy in ("delete", "compact") for t in lista)


def test_so_as_dlqs_nao_tem_schema():
    sem_schema = {t.nome for t in carregar() if not t.schema}
    assert sem_schema == {"dlq.cdc", "dlq.dominio"}


def test_nome_repetido_e_erro(tmp_path: Path):
    arquivo = tmp_path / "t.toml"
    arquivo.write_text(
        '[[topico]]\nnome = "a"\nparticoes = 1\nretencao_dias = 1\n'
        '[[topico]]\nnome = "a"\nparticoes = 1\nretencao_dias = 1\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="repetido"):
        carregar(arquivo)


def _t(nome="x", particoes=3, dias=7) -> Topico:
    return Topico(nome, particoes, dias * DIA_MS, "delete", True)


def test_plano_cria_o_que_falta():
    plano = planejar([_t("a"), _t("b")], {"a": Existente(3, {"retention.ms": str(7 * DIA_MS),
                                                                 "cleanup.policy": "delete"})})
    assert [t.nome for t in plano.criar] == ["b"]
    assert plano.ok == ["a"]
    assert not plano.corrigir and not plano.erros


def test_plano_corrige_retencao_e_politica():
    existente = Existente(3, {"retention.ms": "1000", "cleanup.policy": "compact"})
    plano = planejar([_t("a")], {"a": existente})
    assert plano.corrigir == {
        "a": {"retention.ms": str(7 * DIA_MS), "cleanup.policy": "delete"}
    }


def test_plano_recusa_particoes_divergentes():
    plano = planejar([_t("a", particoes=3)], {"a": Existente(1, {})})
    assert plano.erros and "partições" in plano.erros[0]
    assert not plano.criar


class AdminFalso:
    """Imita o necessário do `AdminClient` para o fluxo de `sincronizar`."""

    def __init__(self, existentes: dict[str, Existente]):
        self.existentes = existentes
        self.criados: list[str] = []
        self.alterados: dict[str, dict[str, str]] = {}


def test_sincronizar_aplica_o_plano(monkeypatch):
    admin = AdminFalso({"a": Existente(3, {"retention.ms": "1", "cleanup.policy": "delete"})})
    monkeypatch.setattr(topicos, "ler_existentes", lambda a: a.existentes)
    monkeypatch.setattr(topicos, "criar", lambda a, lista: a.criados.extend(t.nome for t in lista))
    monkeypatch.setattr(topicos, "corrigir", lambda a, mudancas: a.alterados.update(mudancas))
    plano = topicos.sincronizar(admin, [_t("a"), _t("b", particoes=1)])
    assert admin.criados == ["b"]
    assert admin.alterados == {"a": {"retention.ms": str(7 * DIA_MS)}}
    assert not plano.erros
