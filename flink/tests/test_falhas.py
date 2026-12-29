"""Testes de `flink/falhas.py`, com Kafka, registro e banco falsos."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from flink import falhas as f

CDC = Path(__file__).resolve().parents[2] / "contracts" / "cdc"
AGORA = datetime(2026, 12, 13, 15, 0, tzinfo=UTC)
EXEC = "inj-20261213T150000Z"


class KafkaFalso:
    def __init__(self):
        self.topicos: dict[str, list[f.Mensagem]] = {}

    def produzir(self, topico, chave, valor, cabecalhos):
        fila = self.topicos.setdefault(topico, [])
        fila.append(f.Mensagem(topico, 0, len(fila), chave, valor, dict(cabecalhos),
                               int(AGORA.timestamp() * 1000)))

    def ler(self, topico):
        return list(self.topicos.get(topico, []))


class RegistroFalso:
    def __init__(self):
        self.schemas: dict[int, dict] = {}
        self.ids: dict[str, int] = {}

    def ultimo(self, subject):
        if subject not in self.ids:
            schema = json.loads((CDC / f"{subject}.avsc").read_text(encoding="utf-8"))
            self.ids[subject] = len(self.schemas) + 1
            self.schemas[self.ids[subject]] = schema
        return self.ids[subject], self.schemas[self.ids[subject]]

    def por_id(self, schema_id):
        return self.schemas[schema_id]


class BancoFalso:
    def contrato_real(self):
        return {"contrato_id": 77, "data_contratacao": date(2026, 3, 10)}

    def parcela_real(self):
        return {"parcela_id": 88, "valor_parcela": Decimal("150.00")}


@pytest.fixture
def ambiente():
    return KafkaFalso(), RegistroFalso(), BancoFalso(), f.carregar_catalogo()


def _injetar(ambiente, casos=None):
    kafka, registro, banco, catalogo = ambiente
    return f.injetar(kafka, registro, banco, catalogo, casos, EXEC, agora=lambda: AGORA)


def _depois(kafka, registro, topico, caso):
    m = next(m for m in kafka.ler(topico)
             if m.cabecalhos[f.CABECALHO_INJECAO] == f"{EXEC}:{caso}")
    return f.decodificar(m.valor, registro)[2]["after"]


def test_catalogo_cobre_todas_as_regras_e_o_dominio():
    regras = {c.regra for c in f.carregar_catalogo().casos}
    assert regras == {"DQ-01", "DQ-02", "DQ-03", "DQ-04", "DQ-05", "DQ-06", "DOMINIO"}


def test_chaves_de_teste_sao_negativas():
    catalogo = f.carregar_catalogo()
    for caso in catalogo.casos:
        if caso.tabela:
            linha = {**catalogo.bases[caso.tabela], **caso.valores}
            assert linha[f"{caso.tabela}_id"] < 0, caso.id


def test_injetar_marca_cada_mensagem_e_usa_o_schema_registrado(ambiente):
    kafka, registro, _, catalogo = ambiente
    resultado = _injetar(ambiente)
    assert resultado["gerados_pelo_job"] == ["DOMINIO-severidade-fora-do-enum"]
    mensagens = [m for fila in kafka.topicos.values() for m in fila]
    assert len(mensagens) == len(catalogo.casos) - 1
    assert all(m.cabecalhos[f.CABECALHO_INJECAO].startswith(f"{EXEC}:") for m in mensagens)
    negativo = _depois(kafka, registro, "cdc.core.pagamento", "DQ-02-pagamento-valor-negativo")
    assert negativo["valor"] == Decimal("-10.00")
    assert negativo["pagamento_id"] == -3002
    cheque = _depois(kafka, registro, "cdc.core.pagamento", "DQ-03-pagamento-meio-cheque")
    assert cheque["meio"] == "cheque"


def test_dq04_e_dq05_referenciam_linhas_reais(ambiente):
    kafka, registro, _, _ = ambiente
    _injetar(ambiente, ["DQ-04", "DQ-05"])
    parcela = _depois(kafka, registro, "cdc.core.parcela", "DQ-04-vencimento-antes-da-contratacao")
    assert parcela["contrato_id"] == 77
    assert parcela["data_vencimento"] == (date(2026, 3, 9) - date(1970, 1, 1)).days
    pagamento = _depois(kafka, registro, "cdc.core.pagamento", "DQ-05-pagamento-maior-que-parcela")
    assert pagamento["parcela_id"] == 88
    assert pagamento["valor"] == Decimal("150.01")


def test_dq01_sao_bytes_que_nao_decodificam(ambiente):
    kafka, registro, _, _ = ambiente
    _injetar(ambiente, ["DQ-01"])
    for m in kafka.ler("cdc.core.pagamento"):
        with pytest.raises(Exception):  # noqa: B017
            f.decodificar(m.valor, registro)


def _simular_validador(kafka):
    """O que o validador faria: cada injetado vai à dlq.cdc com a regra do catálogo."""
    regras = {c.id: c.regra for c in f.carregar_catalogo().casos}
    for topico in [t for t in kafka.topicos if t.startswith("cdc.core.")]:
        for m in kafka.ler(topico):
            caso = m.cabecalhos[f.CABECALHO_INJECAO].split(":", 1)[1]
            kafka.produzir(f.DLQ_CDC, m.chave, m.valor, {
                **m.cabecalhos, "dlq.regra": regras[caso], "dlq.topico": topico,
                "dlq.offset": str(m.offset)})


def test_conferir_casa_pelo_cabecalho_e_pula_o_dominio_desligado(ambiente):
    kafka, _, _, catalogo = ambiente
    _injetar(ambiente)
    _simular_validador(kafka)
    rel = f.conferir(kafka, catalogo, EXEC, dominio_ativo=False, esperar_s=0)
    assert rel["ok"] is True
    dominio = next(c for c in rel["casos"] if c["regra_esperada"] == "DOMINIO")
    assert dominio["status"] == "pulado"


def test_conferir_falha_com_caso_faltando_ou_regra_divergente(ambiente):
    kafka, _, _, catalogo = ambiente
    _injetar(ambiente, ["DQ-02", "DQ-03"])
    _simular_validador(kafka)
    # Um DQ-03 que saiu como DQ-02 e um DQ-02 que nunca chegou.
    for m in kafka.topicos[f.DLQ_CDC]:
        if m.cabecalhos["dlq.regra"] == "DQ-03":
            m.cabecalhos["dlq.regra"] = "DQ-02"
    kafka.topicos[f.DLQ_CDC] = [m for m in kafka.topicos[f.DLQ_CDC]
                                if not m.cabecalhos[f.CABECALHO_INJECAO].endswith("saldo-negativo")]
    rel = f.conferir(kafka, catalogo, EXEC, dominio_ativo=False, casos=["DQ-02", "DQ-03"],
                     esperar_s=0)
    assert rel["ok"] is False
    status = {c["caso"]: c["status"] for c in rel["casos"]}
    assert status["DQ-02-contrato-saldo-negativo"] == "faltando"
    assert status["DQ-03-parcela-status-atrasada"] == "divergente"


def test_conferir_dominio_ligado_exige_a_mensagem(ambiente):
    kafka, _, _, catalogo = ambiente
    rel = f.conferir(kafka, catalogo, EXEC, dominio_ativo=True, casos=["DOMINIO"], esperar_s=0)
    assert rel["ok"] is False
    kafka.produzir(f.DLQ_DOMINIO, b"id", b"{}", {"dlq.regra": "DOMINIO"})
    rel = f.conferir(kafka, catalogo, EXEC, dominio_ativo=True, casos=["DOMINIO"], esperar_s=0)
    assert rel["ok"] is True


def test_reprocessar_sem_confirmar_so_lista(ambiente):
    kafka, registro, _, _ = ambiente
    _injetar(ambiente, ["DQ-06"])
    _simular_validador(kafka)
    antes = len(kafka.ler("cdc.core.parcela"))
    itens = f.reprocessar(kafka, registro, regra="DQ-06")
    assert [i["acao"] for i in itens] == ["listado"]
    assert len(kafka.ler("cdc.core.parcela")) == antes


def test_reprocessar_confirmado_reenvia_a_origem_com_cabecalho(ambiente):
    kafka, registro, _, _ = ambiente
    _injetar(ambiente, ["DQ-06"])
    _simular_validador(kafka)
    original = kafka.ler(f.DLQ_CDC)[0]
    itens = f.reprocessar(kafka, registro, offsets=[original.offset], confirmar=True)
    assert itens[0]["acao"] == "reenviado"
    reenviada = kafka.ler("cdc.core.parcela")[-1]
    assert reenviada.valor == original.valor
    assert reenviada.cabecalhos == {f.CABECALHO_REPROCESSADO: str(original.offset)}


def test_reprocessar_aplica_a_correcao(ambiente):
    kafka, registro, _, _ = ambiente
    _injetar(ambiente, ["DQ-02-pagamento-valor-negativo"])
    _simular_validador(kafka)
    f.reprocessar(kafka, registro, regra="DQ-02", correcao={"valor": "10.00"}, confirmar=True)
    corrigida = f.decodificar(kafka.ler("cdc.core.pagamento")[-1].valor, registro)[2]["after"]
    assert corrigida["valor"] == Decimal("10.00")
    assert corrigida["meio"] == "pix"


def test_reprocessar_exige_filtro(ambiente):
    kafka, registro, _, _ = ambiente
    with pytest.raises(f.PreCondicao):
        f.reprocessar(kafka, registro)


# ------------------------------------------------------------------ injeção em volume


class Fonte:
    """Relógio e fonte simulados: cada segundo dormido grava eventos em rajadas."""

    def __init__(self, kafka, por_minuto):
        self.kafka, self.por_minuto, self.agora, self.gravados = kafka, por_minuto, 0.0, 0
        kafka.fim = lambda prefixo: self.gravados + sum(
            len(fila) for t, fila in kafka.topicos.items() if t.startswith(prefixo))
        kafka.confirmar = lambda: None

    def relogio(self):
        return self.agora

    def dormir(self, segundos):
        antes = int(self.agora // 60)
        self.agora += segundos
        # Tudo no fim de cada minuto, como o fechamento do dia simulado.
        self.gravados += self.por_minuto * (int(self.agora // 60) - antes)


def _em_volume(ambiente, por_minuto, taxa_pct=2.0, duracao_s=360):
    kafka, registro, _, catalogo = ambiente
    fonte = Fonte(kafka, por_minuto)
    resultado = f.injetar_em_volume(kafka, registro, catalogo, taxa_pct, duracao_s,
                                    relogio=fonte.relogio, dormir=fonte.dormir, agora=lambda: AGORA)
    return kafka, fonte, resultado


def test_volume_segue_a_taxa_medida_e_respeita_a_duracao(ambiente):
    kafka, fonte, resultado = _em_volume(ambiente, por_minuto=6000)
    injetados = sum(len(fila) for fila in kafka.topicos.values())
    assert injetados == resultado["injetados"]
    assert fonte.agora == 60 + 360, "a medida e a duração pedida"
    assert resultado["eventos_por_segundo"] == 100
    assert resultado["da_fonte"] == 36_000
    assert 2.0 <= resultado["taxa_obtida_pct"] < 2.2
    assert injetados / (injetados + resultado["da_fonte"]) > 0.005, "acima do limite do alerta"
    marca = f"{EXEC}:{f.CASO_EM_VOLUME}"
    assert all(m.cabecalhos[f.CABECALHO_INJECAO] == marca
               for fila in kafka.topicos.values() for m in fila)


def test_pouco_trafego_ainda_passa_do_limite(ambiente):
    _, _, resultado = _em_volume(ambiente, por_minuto=30)
    assert resultado["taxa_obtida_pct"] >= 2.0


def test_volume_recusa_fonte_parada_e_taxa_invalida(ambiente):
    with pytest.raises(f.PreCondicao, match="simulador"):
        _em_volume(ambiente, por_minuto=0)
    assert not ambiente[0].topicos, "nada foi injetado"
    for taxa in (0, 100, -1):
        with pytest.raises(f.PreCondicao):
            _em_volume(ambiente, por_minuto=10, taxa_pct=taxa)


def test_o_caso_em_volume_existe_e_nao_precisa_do_banco():
    (caso,) = [c for c in f.carregar_catalogo().casos if c.id == f.CASO_EM_VOLUME]
    assert caso.ajuste is None and caso.regra == "DQ-02"
