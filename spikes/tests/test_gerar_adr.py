from spikes.config import P3, V1, V2, V3, V4
from spikes.gerar_adr import decidir

TUDO_APROVADO = {V1: "aprovado", V2: "aprovado", V3: "aprovado", V4: "aprovado", P3: "aprovado"}


def test_regra_1_leitura_reprovada_com_gravacao_aprovada_vira_emenda():
    decisao = decidir(TUDO_APROVADO | {V2: "reprovado"})
    assert decisao["regras"] == [1]
    assert decisao["emenda_requisitos"] is True
    assert "emenda aos requisitos" in decisao["caminho_analitico"]


def test_regra_1_vale_mesmo_com_gravacao_reprovada():
    decisao = decidir(TUDO_APROVADO | {V1: "reprovado", V2: "reprovado"})
    assert decisao["regras"] == [1]


def test_regra_2_gravacao_reprovada_com_leitura_aprovada_e_plano_b_do_serving():
    decisao = decidir(TUDO_APROVADO | {V1: "reprovado"})
    assert decisao["regras"] == [2]
    assert "plano B do serving" in decisao["caminho_analitico"]


def test_regra_3_caminho_principal_com_variacao_da_escrita():
    decisao = decidir(TUDO_APROVADO, metodo_v1="python-psycopg")
    assert decisao["regras"] == [3]
    assert decisao["variacao_escrita_driver"] is True
    assert decidir(TUDO_APROVADO, metodo_v1="spark-jdbc")["variacao_escrita_driver"] is False


def test_regra_4_captura_reprovada_usa_banco_local_no_caminho_quente():
    decisao = decidir(TUDO_APROVADO | {V3: "reprovado"})
    assert decisao["regras"] == [3, 4]
    assert "banco em contêiner local" in decisao["caminho_quente"]
    assert decisao["caminho_analitico"].startswith("caminho principal")


def test_captura_aprovada_com_excecao_mantem_o_caminho_quente():
    decisao = decidir(TUDO_APROVADO | {V3: "aprovado_com_excecao"})
    assert 4 not in decisao["regras"]


def test_regra_5_gratuidade_reprovada_usa_banco_local_nas_fases_seguintes():
    decisao = decidir(TUDO_APROVADO | {P3: "reprovado"})
    assert decisao["regras"] == [3, 5]
    assert "plano B" in decisao["banco_fases_seguintes"]


def test_regra_6_memoria_reprovada_so_ajusta_limites():
    decisao = decidir(TUDO_APROVADO | {V4: "reprovado"})
    assert decisao["regras"] == [3, 6]
    assert decisao["caminho_analitico"].startswith("caminho principal")
    assert "ajustar limites" in decisao["memoria"]


def test_sem_vereditos_finais_nao_decide_o_caminho_analitico():
    decisao = decidir({V1: "aprovado_parcial", V2: "pendente"})
    assert decisao["regras"] == []
    assert decisao["caminho_analitico"].startswith("indefinido")
