"""Corpo da mensagem do canal: formato, limites e dados que nunca saem."""

from __future__ import annotations

import json
import re
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

import mensagem

ALERTA = {
    "alerta_id": "0b7d6a52-5f3c-5d1e-9a40-2a8e5f0d1b37",
    "tipo": "VELOCITY_CHECK",
    "severidade": "CRITICO",
    "entidade_tipo": "cpf",
    "entidade_id": "***.118.279-**",
    "descricao": "8 propostas do mesmo CPF em 10 min",
    "metricas": {"qtd_propostas": "8", "limite": "5"},
    "versao_regra": "velocity-v1",
    "janela_inicio": datetime(2026, 1, 5, 17, 42, tzinfo=UTC),
    "janela_fim": datetime(2026, 1, 5, 18, 1, tzinfo=UTC),
    "detectado_em": datetime(2026, 1, 5, 18, 1, 30, tzinfo=UTC),
}


def _resumo(qtd: int = 7, segmentos: int = 3, complemento: int = 0) -> mensagem.Resumo:
    contratos = [mensagem.ContratoResumo(str(99000 + i), Decimal(30000 - i * 100))
                 for i in range(qtd)]
    return mensagem.Resumo(
        resumo_id="5a1b2c3d-0000-5000-8000-000000000001",
        data_referencia=date(2026, 3, 2),
        complemento=complemento,
        qtd_contratos=qtd,
        saldo_total=sum((c.saldo for c in contratos), Decimal("0")),
        segmentos=[mensagem.Segmento("pessoal", f"U{i}", segmentos - i) for i in range(segmentos)],
        contratos=contratos,
    )


_ESCAPE = re.compile(r"\\([^0-9A-Za-z\s])")
_MARCAS = (r"\*\*(.+?)\*\*", r"__(.+?)__", r"~~(.+?)~~", r"\|\|(.+?)\|\|", r"`(.+?)`",
           r"\*(.+?)\*", r"_(.+?)_", r"^>\s(.*)$", r"^#{1,3}\s(.*)$")


def _exibido(texto: str) -> str:
    """O que o leitor vê no canal: os sinais de formatação somem, os escapados ficam."""
    guardados: list[str] = []

    def guardar(achado: re.Match) -> str:
        guardados.append(achado.group(1))
        return chr(0xE000 + len(guardados) - 1)

    texto = _ESCAPE.sub(guardar, texto)
    for marca in _MARCAS:
        texto = re.sub(marca, r"\1", texto, flags=re.MULTILINE | re.DOTALL
                       if not marca.startswith("^") else re.MULTILINE)
    return re.sub("[\ue000-\uf8ff]", lambda a: guardados[ord(a.group()) - 0xE000], texto)


def _campos(corpo) -> dict[str, str]:
    (embed,) = corpo["embeds"]
    return {c["name"]: c["value"] for c in embed["fields"]}


def _texto(corpo) -> str:
    return json.dumps(corpo, ensure_ascii=False)


def test_alerta_de_rajada_segue_o_contrato():
    corpo = mensagem.corpo_alerta(ALERTA)
    assert corpo["username"] == "CreditPulse"
    assert corpo["allowed_mentions"] == {"parse": []}
    (embed,) = corpo["embeds"]
    assert embed["title"] == "Rajada de propostas · CRITICO"
    assert embed["description"] == "8 propostas do mesmo CPF em 10 min"
    assert embed["color"] == 0xC0392B == 12597547
    campos = {c["name"]: c["value"] for c in embed["fields"]}
    assert _exibido(campos["Entidade"]) == "cpf ***.118.279-**"
    assert campos["Janela"] == "05/01/2026 14:42 a 15:01"  # horário de Brasília
    assert _exibido(campos["Métricas"]) == "limite: 5\nqtd_propostas: 8"
    assert campos["Detectado em"] == "05/01/2026 15:01"
    assert embed["footer"]["text"] == f"alerta {ALERTA['alerta_id']} · velocity-v1"


@pytest.mark.parametrize(("tipo", "titulo"), [
    ("VELOCITY_CHECK", "Rajada de propostas"),
    ("CONCENTRACAO", "Concentração de originação"),
])
@pytest.mark.parametrize(("severidade", "cor"), [
    ("CRITICO", 0xC0392B), ("ATENCAO", 0xE67E22), ("INFO", 0x2E86C1),
])
def test_titulo_por_tipo_e_cor_por_severidade(tipo, titulo, severidade, cor):
    (embed,) = mensagem.corpo_alerta(ALERTA | {"tipo": tipo, "severidade": severidade})["embeds"]
    assert embed["title"] == f"{titulo} · {severidade}"
    assert embed["color"] == cor


def test_dispositivo_sai_abreviado():
    dispositivo = "9fad20ad-1c5e-4a3b-9d11-7e0f3c2b8a61"
    corpo = mensagem.corpo_alerta(ALERTA | {"entidade_tipo": "dispositivo",
                                            "entidade_id": dispositivo})
    assert "dispositivo 9fad20ad…" in _texto(corpo)
    assert dispositivo not in _texto(corpo)
    assert "1c5e" not in _texto(corpo)


@pytest.mark.parametrize("cpf", ["123.456.789-09", "12345678909"])
def test_cpf_em_claro_e_recusado(cpf):
    with pytest.raises(mensagem.MensagemInvalida, match="CPF"):
        mensagem.corpo_alerta(ALERTA | {"entidade_id": cpf})


def test_alerta_sem_janela():
    (embed,) = mensagem.corpo_alerta(ALERTA | {"janela_inicio": None,
                                               "janela_fim": None})["embeds"]
    assert {c["name"]: c["value"] for c in embed["fields"]}["Janela"] == "—"


def test_resumo_segue_o_contrato():
    corpo = mensagem.corpo_resumo(_resumo())
    (embed,) = corpo["embeds"]
    assert embed["title"] == "Entrada em mais de 90 dias · 02/03/2026"
    assert embed["description"] == "7 contratos · saldo devedor de R$ 207.900,00"
    assert embed["color"] == 0xC0392B
    campos = {c["name"]: c["value"] for c in embed["fields"]}
    assert campos["Segmentos"] == "pessoal/U0: 3\npessoal/U1: 2\npessoal/U2: 1"
    assert campos["Maiores saldos"].splitlines()[0] == "contrato 99000: R$ 30.000,00"
    assert "e mais" not in campos["Maiores saldos"]
    assert embed["footer"]["text"] == "resumo 5a1b2c3d-0000-5000-8000-000000000001 · complemento 0"


def test_resumo_corta_em_10_contratos_e_3_segmentos():
    (embed,) = mensagem.corpo_resumo(_resumo(qtd=25, segmentos=8))["embeds"]
    campos = {c["name"]: c["value"] for c in embed["fields"]}
    linhas = campos["Maiores saldos"].splitlines()
    assert len(linhas) == 11
    assert linhas[-1] == "e mais 15"
    segmentos = campos["Segmentos"].splitlines()
    assert len(segmentos) == 4
    assert segmentos[-1] == "e mais 5"


def test_complemento_no_titulo():
    (embed,) = mensagem.corpo_resumo(_resumo(complemento=2))["embeds"]
    assert embed["title"] == "Entrada em mais de 90 dias · 02/03/2026 (complemento 2)"
    assert embed["footer"]["text"].endswith("complemento 2")


def test_um_contrato_no_singular():
    (embed,) = mensagem.corpo_resumo(_resumo(qtd=1))["embeds"]
    assert embed["description"].startswith("1 contrato · ")


@pytest.mark.parametrize(("valor", "texto"), [
    (Decimal("84210.55"), "R$ 84.210,55"),
    (Decimal("0"), "R$ 0,00"),
    (Decimal("1234567.5"), "R$ 1.234.567,50"),
    ("999.999", "R$ 1.000,00"),
])
def test_reais_no_formato_brasileiro(valor, texto):
    assert mensagem.reais(valor) == texto


def test_textos_longos_sao_cortados_dentro_dos_limites():
    corpo = mensagem.corpo_alerta(ALERTA | {
        "descricao": "x" * 5000,
        "metricas": {f"m{i:03d}": "y" * 50 for i in range(60)},
    })
    (embed,) = corpo["embeds"]
    assert len(embed["description"]) <= 4096
    assert all(len(c["value"]) <= 1024 for c in embed["fields"])
    mensagem.conferir_limites(corpo)


@pytest.mark.parametrize(("embed", "trecho"), [
    ({"title": "t" * 257}, "título"),
    ({"description": "d" * 4097}, "descrição"),
    ({"fields": [{"name": "n", "value": "v"}] * 26}, "25 campos"),
    ({"fields": [{"name": "n" * 257, "value": "v"}]}, "nome de campo"),
    ({"fields": [{"name": "n", "value": "v" * 1025}]}, "valor de campo"),
    ({"footer": {"text": "r" * 2049}}, "rodapé"),
    ({"description": "d" * 4000, "fields": [{"name": "n", "value": "v" * 1000}] * 3}, "6.000"),
    ({"description": "veja https://discord.com/api/webhooks/1/abc"}, "webhook"),
])
def test_limites_do_discord(embed, trecho):
    with pytest.raises(mensagem.MensagemInvalida, match=trecho):
        mensagem.conferir_limites({"embeds": [embed]})


def test_nenhuma_url_de_webhook_no_corpo():
    for corpo in (mensagem.corpo_alerta(ALERTA), mensagem.corpo_resumo(_resumo(qtd=30))):
        assert "webhooks" not in _texto(corpo)


MASCARA = "***.456.789-**"


def test_leitor_do_teste_enxerga_a_formatacao():
    # Sem escape, a máscara perde asteriscos: é o defeito que os testes abaixo barram.
    assert _exibido(MASCARA) != MASCARA
    assert _exibido("# título") == "título" and _exibido("a_b_c") == "abc"


def test_mascara_do_cpf_aparece_inteira():
    corpo = mensagem.corpo_alerta(ALERTA | {
        "entidade_id": MASCARA,
        "descricao": f"8 propostas do CPF {MASCARA} em 10 min",
        "metricas": {"cpf": MASCARA, "outro": MASCARA},
    })
    assert _exibido(_campos(corpo)["Entidade"]) == f"cpf {MASCARA}"
    assert _exibido(corpo["embeds"][0]["description"]) == f"8 propostas do CPF {MASCARA} em 10 min"
    assert _exibido(_campos(corpo)["Métricas"]) == f"cpf: {MASCARA}\noutro: {MASCARA}"


@pytest.mark.parametrize("texto", [
    "*a* **b**", "_a_ __b__", "~~a~~", "||a||", "`a`", "> citação", "# título", "c:\\*x*", "\\",
])
def test_nenhum_sinal_vira_formatacao(texto):
    corpo = mensagem.corpo_alerta(ALERTA | {"descricao": texto, "metricas": {"m": texto}})
    assert _exibido(corpo["embeds"][0]["description"]) == texto
    assert _exibido(_campos(corpo)["Métricas"]) == f"m: {texto}"


@pytest.mark.parametrize("sobra", range(4))
def test_corte_depois_do_escape_sem_barra_solta(sobra):
    descricao = "x" * sobra + "*" * 5000
    corpo = mensagem.corpo_alerta(ALERTA | {"descricao": descricao, "metricas": {"m": descricao}})
    mensagem.conferir_limites(corpo)
    for texto, limite in ((corpo["embeds"][0]["description"], 4096),
                          (_campos(corpo)["Métricas"], 1024)):
        assert limite - 1 <= len(texto) <= limite
        exibido = _exibido(texto)
        assert exibido.endswith("*…") and "\\" not in exibido


def test_resumo_sem_formatacao_acidental():
    resumo = mensagem.Resumo(
        resumo_id="r", data_referencia=date(2026, 3, 2), complemento=0, qtd_contratos=1,
        saldo_total=Decimal("10"), segmentos=[mensagem.Segmento("cartao_de_credito", "S_P_", 1)],
        contratos=[mensagem.ContratoResumo("9_9_9", Decimal("10"))])
    corpo = mensagem.corpo_resumo(resumo)
    assert _exibido(_campos(corpo)["Segmentos"]) == "cartao_de_credito/S_P_: 1"
    assert _exibido(_campos(corpo)["Maiores saldos"]) == "contrato 9_9_9: R$ 10,00"
    assert _exibido(corpo["embeds"][0]["description"]) == "1 contrato · saldo devedor de R$ 10,00"


def test_alerta_original_nao_muda():
    alerta = ALERTA | {"entidade_id": MASCARA}
    copia = json.loads(json.dumps(alerta, default=str))
    mensagem.corpo_alerta(alerta)
    assert json.loads(json.dumps(alerta, default=str)) == copia
