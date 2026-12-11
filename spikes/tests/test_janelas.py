from datetime import UTC, datetime, timedelta

import pytest

from spikes import janelas, registro
from spikes.config import V1, iso

BASE = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)


def test_abertura_e_fechamento(tmp_path):
    janelas.abrir("sonda-banco", BASE, tmp_path)
    assert janelas.janela_aberta_agora("sonda-banco", BASE + timedelta(minutes=5), tmp_path)
    assert janelas.janela_aberta_agora(V1, BASE + timedelta(minutes=5), tmp_path) is None
    janela = janelas.fechar(BASE + timedelta(minutes=20), tmp_path)
    assert janela["duracao_min"] == 20.0
    assert janela["violacao"] is False
    assert janelas.janela_aberta(diretorio=tmp_path) is None
    assert janelas.violacoes(BASE + timedelta(hours=3), tmp_path) == []


def test_janela_acima_de_60_min_e_violacao_e_descarta_execucoes(tmp_path):
    janelas.abrir(V1, BASE, tmp_path)
    for minuto in (10, 70):
        registro.anexar_execucao(
            V1,
            {
                "inicio": iso(BASE + timedelta(minutes=minuto)),
                "fim": iso(BASE + timedelta(minutes=minuto + 1)),
                "metodo": "python-psycopg",
                "sucesso": True,
            },
            tmp_path,
        )
    assert janelas.janela_aberta_agora(V1, BASE + timedelta(minutes=61), tmp_path) is None
    assert janelas.violacoes(BASE + timedelta(minutes=61), tmp_path)
    janela = janelas.fechar(BASE + timedelta(minutes=75), tmp_path)
    assert janela["violacao"] is True
    assert janela["execucoes_descartadas"] == [2]
    assert registro.carregar(V1, tmp_path)["veredito"] == "aprovado_parcial"


def test_motivo_fora_do_enum_rejeitado(tmp_path):
    with pytest.raises(janelas.JanelaInvalida):
        janelas.abrir("V2-leitura-adls", BASE, tmp_path)


def test_duas_janelas_abertas_rejeitadas(tmp_path):
    janelas.abrir("sonda-banco", BASE, tmp_path)
    with pytest.raises(janelas.JanelaInvalida):
        janelas.abrir(V1, BASE + timedelta(minutes=1), tmp_path)


def test_fechar_sem_janela_aberta(tmp_path):
    with pytest.raises(janelas.JanelaInvalida):
        janelas.fechar(BASE, tmp_path)
