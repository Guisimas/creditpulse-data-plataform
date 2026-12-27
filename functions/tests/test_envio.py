"""Máquina de estados do envio contra um Postgres descartável (S001 a S003), com o papel
`alerta_envio` e um canal falso que registra cada pedido."""

from __future__ import annotations

import json
import logging
import threading
import uuid
from datetime import UTC, date, datetime

import psycopg
import pytest

import discord
import envio
import registro
from db.tests.fixtures import dsn_papel
from db.tests.test_serving import ALERTA, POSICAO

WEBHOOK = "https://discord.com/api/webhooks/123/segredo-do-teste"
DIA = date(2026, 3, 2)


class CanalFalso:
    """Faz o papel do Discord: devolve o resultado programado e guarda cada corpo recebido."""

    def __init__(self) -> None:
        self.pedidos: list[dict] = []
        self.situacao = "enviado"
        self.motivo: str | None = None

    def __call__(self, corpo) -> discord.Resultado:
        self.pedidos.append(corpo)
        if self.situacao == "enviado":
            return discord.Resultado("enviado", 1, mensagem_id=str(1000 + len(self.pedidos)),
                                     enviado_em=datetime(2026, 3, 2, 12, 0, tzinfo=UTC))
        return discord.Resultado(self.situacao, 1, motivo=self.motivo)


@pytest.fixture
def admin(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as conn:
        conn.execute("TRUNCATE serving.alerta, serving.resumo_envio, serving.posicao_contrato")
        yield conn


@pytest.fixture
def conectar(banco_serving):
    dsn = dsn_papel(banco_serving, "alerta_envio")
    return lambda: psycopg.connect(dsn)


@pytest.fixture
def canal() -> CanalFalso:
    return CanalFalso()


@pytest.fixture
def logs(caplog):
    registro.configurar_logs()
    caplog.set_level(logging.INFO, logger="creditpulse.alertas")

    def eventos() -> list[dict]:
        return [json.loads(r.getMessage()) for r in caplog.records
                if r.name == "creditpulse.alertas"]

    return eventos


def _alerta(admin, **campos) -> str:
    alerta_id = str(uuid.uuid4())
    linha = dict(ALERTA) | {"alerta_id": alerta_id} | campos
    admin.execute(
        f"INSERT INTO serving.alerta ({', '.join(linha)}) "
        f"VALUES ({', '.join(['%s'] * len(linha))})", list(linha.values()),
    )
    return alerta_id


def _faixa(admin, contrato_id: int, saldo: str, uf: str = "BA", dia: date = DIA, **campos) -> str:
    admin.execute(
        "INSERT INTO serving.posicao_contrato (contrato_id, cliente_id, modalidade, uf, safra, "
        "saldo_devedor, dias_atraso, faixa_atraso, provisao_estimada, status, data_referencia, "
        "lsn) VALUES (%s, %s, %s, %s, %s, %s, 91, 'mais_90', 0, 'ativo', %s, 1) "
        "ON CONFLICT DO NOTHING",
        [contrato_id, POSICAO["cliente_id"], "pessoal", uf, POSICAO["safra"], saldo, dia],
    )
    metricas = {"dias_atraso": "91", "saldo_devedor": saldo, "faixa_anterior": "61_90",
                "data_referencia": dia.isoformat()}
    return _alerta(admin, tipo="FAIXA_ATRASO", severidade="CRITICO", entidade_tipo="contrato",
                   entidade_id=str(contrato_id), descricao=f"Contrato {contrato_id} entrou",
                   metricas=json.dumps(metricas), versao_regra="faixa-v1", janela_inicio=None,
                   janela_fim=None, **campos)


def _evento_alerta(alerta_id: str, reenvio: bool = False, **dados) -> dict:
    return {"id": alerta_id, "type": envio.TIPO_ALERTA,
            "data": {"alerta_id": alerta_id, "tipo": "VELOCITY_CHECK", "reenvio": reenvio,
                     **dados}}


def _evento_resumo(ids: list[str], reenvio: bool = False, dia: date = DIA) -> dict:
    return {"id": str(uuid.uuid4()), "type": envio.TIPO_RESUMO,
            "data": {"data_referencia": dia.isoformat(), "alerta_ids": ids, "reenvio": reenvio}}


def _linha(admin, alerta_id: str) -> dict:
    cur = admin.cursor(row_factory=psycopg.rows.dict_row)
    return cur.execute("SELECT * FROM serving.alerta WHERE alerta_id = %s", [alerta_id]).fetchone()


def _resumos(admin) -> list[dict]:
    cur = admin.cursor(row_factory=psycopg.rows.dict_row)
    return cur.execute("SELECT * FROM serving.resumo_envio ORDER BY complemento").fetchall()


def _processar(evento, conectar, canal, **extra) -> str:
    return envio.processar(evento, conectar, canal, dormir=lambda s: None, **extra)


# ---------------------------------------------------------------- alerta individual


def test_reserva_e_envio_gravam_o_que_o_canal_devolveu(admin, conectar, canal, logs):
    alerta_id = _alerta(admin)
    assert _processar(_evento_alerta(alerta_id), conectar, canal) == "enviado"
    linha = _linha(admin, alerta_id)
    assert linha["status_envio"] == "enviado"
    assert linha["mensagem_id"] == "1001"
    assert linha["enviado_em"] == datetime(2026, 3, 2, 12, 0, tzinfo=UTC)
    assert linha["tentativas"] == 1
    assert linha["motivo"] is None
    assert len(canal.pedidos) == 1
    nomes = [e["evento"] for e in logs()]
    assert nomes == ["evento_recebido", "alerta_reservado", "alerta_enviado"]
    assert all(e.get("alerta_id") == alerta_id for e in logs())


@pytest.mark.parametrize("status", ["enviado", "enviando"])
def test_reentrega_e_ignorada_sem_pedido(admin, conectar, canal, logs, status):
    campos = {"status_envio": status, "reservado_em": datetime.now(UTC)}
    if status == "enviado":
        campos |= {"enviado_em": datetime.now(UTC), "mensagem_id": "77"}
    alerta_id = _alerta(admin, **campos)
    for reenvio in (False, True):
        assert _processar(_evento_alerta(alerta_id, reenvio), conectar, canal) \
            == "duplicata_ignorada"
    assert canal.pedidos == []
    assert _linha(admin, alerta_id)["status_envio"] == status
    assert "duplicata_ignorada" in [e["evento"] for e in logs()]


def test_segunda_entrega_do_mesmo_evento_nao_reenvia(admin, conectar, canal):
    alerta_id = _alerta(admin)
    _processar(_evento_alerta(alerta_id), conectar, canal)
    assert _processar(_evento_alerta(alerta_id), conectar, canal) == "duplicata_ignorada"
    assert len(canal.pedidos) == 1


def test_alerta_ausente_falha_a_invocacao_depois_da_espera(conectar, canal, logs, admin):
    esperas: list[float] = []
    with pytest.raises(envio.LinhaAusente):
        envio.processar(_evento_alerta(str(uuid.uuid4())), conectar, canal,
                        dormir=esperas.append, espera_s=0.05)
    assert canal.pedidos == []
    assert esperas and set(esperas) == {envio.INTERVALO_LINHA_S}
    assert [e["evento"] for e in logs()][-2:] == ["aguardando_linha", "linha_ausente"]
    assert envio.ESPERA_LINHA_S == 20.0


def test_alerta_que_aparece_no_meio_da_espera_e_enviado(admin, conectar, canal):
    alerta_id = str(uuid.uuid4())

    def dormir(_segundos):
        if not _linha(admin, alerta_id):
            _alerta_com_id(admin, alerta_id)

    assert envio.processar(_evento_alerta(alerta_id), conectar, canal, dormir=dormir) == "enviado"
    assert len(canal.pedidos) == 1


def _alerta_com_id(admin, alerta_id: str) -> None:
    linha = dict(ALERTA) | {"alerta_id": alerta_id}
    admin.execute(
        f"INSERT INTO serving.alerta ({', '.join(linha)}) "
        f"VALUES ({', '.join(['%s'] * len(linha))})", list(linha.values()),
    )


def test_falha_comprovada_grava_o_motivo(admin, conectar, canal, logs):
    canal.situacao, canal.motivo = "falhou", "http_404"
    alerta_id = _alerta(admin)
    assert _processar(_evento_alerta(alerta_id), conectar, canal) == "falhou"
    linha = _linha(admin, alerta_id)
    assert (linha["status_envio"], linha["motivo"]) == ("falhou", "http_404")
    (falha,) = [e for e in logs() if e["evento"] == "alerta_falhou"]
    assert falha["motivo"] == "http_404"


def test_falhou_so_volta_com_reenvio(admin, conectar, canal):
    canal.situacao, canal.motivo = "falhou", "http_500"
    alerta_id = _alerta(admin)
    _processar(_evento_alerta(alerta_id), conectar, canal)
    canal.situacao = "enviado"
    assert _processar(_evento_alerta(alerta_id), conectar, canal) == "duplicata_ignorada"
    assert _processar(_evento_alerta(alerta_id, reenvio=True), conectar, canal) == "enviado"
    linha = _linha(admin, alerta_id)
    assert linha["status_envio"] == "enviado"
    assert linha["tentativas"] == 2
    assert len(canal.pedidos) == 2


def test_envio_incerto_so_volta_com_pedido_explicito(admin, conectar, canal):
    canal.situacao, canal.motivo = "incerto", "envio_incerto"
    alerta_id = _alerta(admin)
    assert _processar(_evento_alerta(alerta_id), conectar, canal) == "falhou"
    assert _linha(admin, alerta_id)["motivo"] == "envio_incerto"
    canal.situacao = "enviado"
    assert _processar(_evento_alerta(alerta_id, reenvio=True), conectar, canal) \
        == "duplicata_ignorada"
    assert _processar(_evento_alerta(alerta_id, incluir_incertos=True), conectar, canal) \
        == "duplicata_ignorada"  # sem reenvio, o pedido explícito não vale
    assert _processar(_evento_alerta(alerta_id, reenvio=True, incluir_incertos=True),
                      conectar, canal) == "enviado"
    assert len(canal.pedidos) == 2


def test_mensagem_invalida_falha_sem_pedido(admin, conectar, canal):
    alerta_id = _alerta(admin, entidade_id="123.456.789-09")
    assert _processar(_evento_alerta(alerta_id), conectar, canal) == "falhou"
    assert canal.pedidos == []
    assert _linha(admin, alerta_id)["motivo"].startswith("mensagem_invalida")


def test_evento_fora_do_contrato(conectar, canal):
    for evento in ({"type": "outro", "data": {}},
                   {"type": envio.TIPO_ALERTA, "data": {"alerta_id": "nao-e-uuid"}},
                   {"type": envio.TIPO_RESUMO, "data": {"data_referencia": "2026-03-02",
                                                         "alerta_ids": []}}):
        with pytest.raises(envio.EventoInvalido):
            _processar(evento, conectar, canal)
    assert canal.pedidos == []


def test_faixa_atraso_nao_sai_como_alerta_individual(admin, conectar, canal):
    alerta_id = _faixa(admin, 1, "100.00")
    assert _processar(_evento_alerta(alerta_id), conectar, canal) == "duplicata_ignorada"
    assert canal.pedidos == []


def test_reservas_concorrentes_enviam_uma_vez(admin, conectar, canal):
    alerta_id = _alerta(admin)
    resultados: list[str] = []
    barreira = threading.Barrier(4)

    def rodar():
        barreira.wait()
        resultados.append(_processar(_evento_alerta(alerta_id), conectar, canal))

    tarefas = [threading.Thread(target=rodar) for _ in range(4)]
    for t in tarefas:
        t.start()
    for t in tarefas:
        t.join()
    assert sorted(resultados) == ["duplicata_ignorada"] * 3 + ["enviado"]
    assert len(canal.pedidos) == 1


# ---------------------------------------------------------------- resumo


def test_resumo_cria_complemento_zero_e_marca_os_alertas(admin, conectar, canal, logs):
    ids = [_faixa(admin, 1, "1000.00"), _faixa(admin, 2, "2500.50", uf="SP"),
           _faixa(admin, 3, "10.00")]
    assert _processar(_evento_resumo(ids), conectar, canal) == "enviado"
    (resumo,) = _resumos(admin)
    assert resumo["complemento"] == 0
    assert resumo["resumo_id"] == uuid.UUID(envio.resumo_id(DIA, 0))
    assert resumo["qtd_contratos"] == 3
    assert str(resumo["saldo_total"]) == "3510.50"
    assert (resumo["status_envio"], resumo["mensagem_id"]) == ("enviado", "1001")
    for alerta_id in ids:
        linha = _linha(admin, alerta_id)
        assert linha["resumo_id"] == resumo["resumo_id"]
        assert linha["status_envio"] == "enviado"
        assert linha["mensagem_id"] == "1001"
    (corpo,) = canal.pedidos
    (embed,) = corpo["embeds"]
    assert embed["title"] == "Entrada em mais de 90 dias · 02/03/2026"
    campos = {c["name"]: c["value"] for c in embed["fields"]}
    assert campos["Maiores saldos"].splitlines()[0] == "contrato 2: R$ 2.500,50"
    assert campos["Segmentos"] == "pessoal/BA: 2\npessoal/SP: 1"
    reservado = next(e for e in logs() if e["evento"] == "alerta_reservado")
    assert reservado["resumo_id"] == str(resumo["resumo_id"])
    assert sorted(reservado["alerta_ids"]) == sorted(ids)


def test_segundo_evento_do_dia_vira_complemento(admin, conectar, canal):
    primeiros = [_faixa(admin, 1, "100.00")]
    _processar(_evento_resumo(primeiros), conectar, canal)
    novos = [_faixa(admin, 2, "200.00"), _faixa(admin, 3, "300.00")]
    # O evento repete um alerta já enviado: só os pendentes entram no complemento.
    assert _processar(_evento_resumo(primeiros + novos), conectar, canal) == "enviado"
    resumos = _resumos(admin)
    assert [(r["complemento"], r["qtd_contratos"]) for r in resumos] == [(0, 1), (1, 2)]
    assert canal.pedidos[1]["embeds"][0]["title"].endswith("(complemento 1)")
    assert _linha(admin, primeiros[0])["resumo_id"] == resumos[0]["resumo_id"]


def test_resumo_com_todos_ja_enviados_nao_envia(admin, conectar, canal, logs):
    ids = [_faixa(admin, 1, "100.00"), _faixa(admin, 2, "200.00")]
    _processar(_evento_resumo(ids), conectar, canal)
    assert _processar(_evento_resumo(ids), conectar, canal) == "duplicata_ignorada"
    assert _processar(_evento_resumo(ids, reenvio=True), conectar, canal) == "duplicata_ignorada"
    assert len(canal.pedidos) == 1
    assert len(_resumos(admin)) == 1


def test_resumo_que_falha_e_reenviado_como_complemento(admin, conectar, canal):
    canal.situacao, canal.motivo = "falhou", "http_500"
    ids = [_faixa(admin, 1, "100.00")]
    assert _processar(_evento_resumo(ids), conectar, canal) == "falhou"
    assert _resumos(admin)[0]["status_envio"] == "falhou"
    assert _linha(admin, ids[0])["status_envio"] == "falhou"
    canal.situacao = "enviado"
    assert _processar(_evento_resumo(ids), conectar, canal) == "duplicata_ignorada"
    assert _processar(_evento_resumo(ids, reenvio=True), conectar, canal) == "enviado"
    assert [r["status_envio"] for r in _resumos(admin)] == ["falhou", "enviado"]
    soma = admin.execute(
        "SELECT sum(qtd_contratos) FROM serving.resumo_envio WHERE status_envio = 'enviado'"
    ).fetchone()[0]
    enviados = admin.execute(
        "SELECT count(*) FROM serving.alerta WHERE tipo = 'FAIXA_ATRASO' "
        "AND status_envio = 'enviado'"
    ).fetchone()[0]
    assert soma == enviados == 1


def test_resumos_concorrentes_do_mesmo_dia_nao_repetem_alerta(admin, conectar, canal):
    ids = [_faixa(admin, i, "10.00") for i in range(1, 7)]
    barreira = threading.Barrier(3)
    resultados: list[str] = []

    def rodar():
        barreira.wait()
        resultados.append(_processar(_evento_resumo(ids), conectar, canal))

    tarefas = [threading.Thread(target=rodar) for _ in range(3)]
    for t in tarefas:
        t.start()
    for t in tarefas:
        t.join()
    assert sorted(resultados) == ["duplicata_ignorada"] * 2 + ["enviado"]
    assert len(canal.pedidos) == 1
    assert [r["qtd_contratos"] for r in _resumos(admin)] == [6]


def test_resumo_espera_alerta_ausente(conectar, canal, admin):
    ids = [_faixa(admin, 1, "10.00"), str(uuid.uuid4())]
    with pytest.raises(envio.LinhaAusente):
        envio.processar(_evento_resumo(ids), conectar, canal, dormir=lambda s: None,
                        espera_s=0.05)
    assert canal.pedidos == []
    assert _resumos(admin) == []


# ---------------------------------------------------------------- varredura


def test_varredura_marca_reservas_presas_e_pendentes_abandonados(admin, conectar, logs):
    preso = _alerta(admin, status_envio="enviando",
                    reservado_em=datetime(2020, 1, 1, tzinfo=UTC))
    recente = _alerta(admin, status_envio="enviando", reservado_em=datetime.now(UTC))
    abandonado = _alerta(admin)
    admin.execute("UPDATE serving.alerta SET gravado_em = now() - interval '13 minutes' "
                  "WHERE alerta_id = %s", [abandonado])
    novo = _alerta(admin)
    contagem = envio.varrer(conectar)
    assert contagem == {"envio_incerto": 1, "resumos_incertos": 0, "nao_entregue": 1}
    assert (_linha(admin, preso)["status_envio"], _linha(admin, preso)["motivo"]) \
        == ("falhou", "envio_incerto")
    assert _linha(admin, recente)["status_envio"] == "enviando"
    assert (_linha(admin, abandonado)["status_envio"], _linha(admin, abandonado)["motivo"]) \
        == ("falhou", "nao_entregue")
    assert _linha(admin, novo)["status_envio"] == "pendente"
    varridos = {e["alerta_id"]: e["motivo"] for e in logs() if e["evento"] == "alerta_varrido"}
    assert varridos == {preso: "envio_incerto", abandonado: "nao_entregue"}


def test_varredura_marca_resumo_preso(admin, conectar):
    ids = [_faixa(admin, 1, "10.00")]
    canal = CanalFalso()
    _processar(_evento_resumo(ids), conectar, canal)
    admin.execute("UPDATE serving.resumo_envio SET status_envio = 'enviando', enviado_em = NULL, "
                  "mensagem_id = NULL, reservado_em = now() - interval '3 minutes'")
    assert envio.varrer(conectar)["resumos_incertos"] == 1
    assert _resumos(admin)[0]["motivo"] == "envio_incerto"


# ---------------------------------------------------------------- papel, logs e configuração


def test_o_papel_usado_e_o_alerta_envio(conectar):
    with conectar() as conn:
        assert conn.execute("SELECT current_user").fetchone()[0] == "alerta_envio"
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("UPDATE serving.alerta SET descricao = 'x'")


def test_logs_sem_entidade_e_sem_webhook(admin, conectar, canal, logs, caplog):
    alerta_id = _alerta(admin, entidade_id="***.999.888-**")
    canal.situacao, canal.motivo = "falhou", f"erro em {WEBHOOK}"
    _processar(_evento_alerta(alerta_id), conectar, canal)
    _processar(_evento_resumo([_faixa(admin, 4242, "10.00")]), conectar, CanalFalso())
    texto = "\n".join(r.getMessage() for r in caplog.records)
    assert "***.999.888-**" not in texto
    assert all("entidade_id" not in e and "entidade" not in e for e in logs())
    (falha,) = [e for e in logs() if e["evento"] == "alerta_falhou"]
    assert falha["motivo"] == "erro em <webhook>"
    assert _linha(admin, alerta_id)["motivo"] == "erro em <webhook>"
    assert "discord.com/api/webhooks" not in texto
    assert "segredo-do-teste" not in texto
    eventos = {e["evento"] for e in logs()}
    assert {"evento_recebido", "alerta_reservado", "alerta_falhou", "alerta_enviado"} <= eventos


def test_configuracao_ausente_e_dsn_com_verify_full():
    ambiente = {"PG_HOST": "pg.exemplo", "PG_BANCO_SERVING": "serving",
                "PG_ALERTA_ENVIO_USUARIO": "alerta_envio", "PG_ALERTA_ENVIO_SENHA": "x",
                "DISCORD_WEBHOOK_URL": WEBHOOK}
    assert envio.faltando(ambiente) == []
    dsn = psycopg.conninfo.conninfo_to_dict(envio.dsn(ambiente))
    assert dsn["sslmode"] == "verify-full"
    assert dsn["sslrootcert"].endswith("raiz-postgres-azure.pem")
    assert dsn["user"] == "alerta_envio"
    sem = {k: v for k, v in ambiente.items() if k != "DISCORD_WEBHOOK_URL"}
    assert envio.faltando(sem) == ["DISCORD_WEBHOOK_URL"]
    with pytest.raises(envio.ConfiguracaoAusente, match="DISCORD_WEBHOOK_URL"):
        envio.dsn(sem)
