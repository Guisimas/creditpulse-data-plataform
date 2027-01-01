"""Integração da captura com Postgres, Redpanda e Kafka Connect descartáveis.

Os testes compartilham uma pilha por sessão e rodam na ordem do arquivo: primeiro os da captura
(retrato, envelope, decimais, `before`), depois os da retomada (paradas, reinícios, batimento,
ciclo de sessão) e por fim o da evolução do schema (V008 com o conector ligado). Precisam de
Docker (marcador `lento`).
"""

from __future__ import annotations

import itertools
import threading
import time
import uuid
from decimal import Decimal

import psycopg
import pytest

from connect import slot as slot_mod
from connect.reconciliar import (
    TABELAS,
    EstadoTabela,
    evento_de,
    ler_topicos,
    reconciliar_estado,
    reconciliar_retrato,
)
from connect.tests.conftest import (
    esperar_ate,
    esperar_retrato,
    executar_sql,
    simular_ao_vivo,
)
from connect.topicos import carregar
from observability.monitor.coletas import Conector, LatenciaDaCaptura

pytestmark = pytest.mark.lento

QUEDA_S = 90


def _mensagens(pilha, topico: str) -> list[tuple[object, dict | None]]:
    return [(k, v) for _, k, v in ler_topicos([topico], pilha.bootstrap, pilha.registro)]


def _reconciliar(pilha) -> dict:
    return reconciliar_estado(pilha.dsn_debezium, pilha.bootstrap, pilha.registro,
                              espera_simulador_s=3)


def _sem_diferenca(relatorio: dict) -> None:
    falhas = [t for t in relatorio["tabelas"] if not t["ok"]]
    assert relatorio["ok"], falhas


def _linhas_core(dsn: str):
    """Cria um cliente, uma proposta, um contrato, uma parcela e um pagamento válidos."""
    from db.tests.casos_constraints import Ctx, base, inserir

    with psycopg.connect(dsn) as conn:
        hoje, agora = conn.execute(
            "SELECT (now() AT TIME ZONE 'America/Sao_Paulo')::date, now()"
        ).fetchone()
        ctx = Ctx(conn=conn, hoje=hoje, agora=agora)
        # CPFs e chaves novos a cada chamada (o contador do Ctx começa sempre em 1).
        ctx._seq = itertools.count(uuid.uuid4().int % 90_000_000)
        ctx.cliente_id = inserir(conn, "cliente", base("cliente", ctx), "cliente_id")
        contrato = base("contrato", ctx)
        ctx.contrato_id = inserir(conn, "contrato", contrato, "contrato_id")
        ctx.proposta_com_contrato = contrato["proposta_id"]
        ctx.parcela_id = inserir(conn, "parcela", base("parcela", ctx) | {"numero": 1},
                                 "parcela_id")
        pagamento = base("pagamento", ctx)
        inserir(conn, "pagamento", pagamento)
        conn.commit()
        return ctx.cliente_id, ctx.proposta_com_contrato, ctx.contrato_id, ctx.parcela_id


def _por_chave(mensagens, chave):
    def k(bruta):
        return next(iter(bruta.values())) if isinstance(bruta, dict) else bruta

    return [v for c, v in mensagens if k(c) == chave]


# ====================================================================== captura


def test_retrato_com_contagem_igual(captura):
    relatorio: dict = {}

    def bate() -> bool:
        # A métrica do Debezium avisa o fim da leitura das tabelas, e as últimas linhas ainda
        # podem estar na fila do Connect, a caminho do tópico.
        relatorio.update(
            reconciliar_retrato(captura.dsn_debezium, captura.bootstrap, captura.registro)
        )
        return relatorio["ok"]

    try:
        esperar_ate(bate, timeout_s=120, passo_s=2)
    except TimeoutError:
        _sem_diferenca(relatorio)
    assert all(t["repetidos"] == 0 for t in relatorio["tabelas"])


def test_topicos_com_particoes_e_retencao(captura):
    from confluent_kafka.admin import AdminClient

    from connect.topicos import ler_existentes

    existentes = ler_existentes(AdminClient({"bootstrap.servers": captura.bootstrap}))
    for topico in carregar():
        assert topico.nome in existentes, topico.nome
        assert existentes[topico.nome].particoes == topico.particoes
        assert existentes[topico.nome].configs["retention.ms"] == str(topico.retencao_ms)


def test_envelope_insercao_alteracao_e_remocao(captura):
    cliente_id, proposta_id, contrato_id, parcela_id = _linhas_core(captura.dsn_admin)
    with psycopg.connect(captura.dsn_admin, autocommit=True) as conn:
        conn.execute("UPDATE core.contrato SET saldo_devedor = 950.00 WHERE contrato_id = %s",
                     (contrato_id,))
        conn.execute("DELETE FROM core.pagamento WHERE parcela_id = %s", (parcela_id,))
        conn.execute("DELETE FROM core.parcela WHERE parcela_id = %s", (parcela_id,))
        conn.execute("DELETE FROM core.contrato WHERE contrato_id = %s", (contrato_id,))
        conn.execute("DELETE FROM core.proposta WHERE cliente_id = %s", (cliente_id,))
        conn.execute("DELETE FROM core.cliente WHERE cliente_id = %s", (cliente_id,))

    def contrato_completo():
        msgs = _por_chave(_mensagens(captura, "cdc.core.contrato"), contrato_id)
        return len(msgs) >= 4  # c, u, d e a marca de remoção

    esperar_ate(contrato_completo, timeout_s=60)
    msgs = _por_chave(_mensagens(captura, "cdc.core.contrato"), contrato_id)
    ops = [m["op"] if m else None for m in msgs]
    assert ops == ["c", "u", "d", None]
    criado, alterado, removido, _ = msgs
    assert set(criado["source"]) >= {"table", "schema", "lsn", "txId", "ts_ms"}
    assert criado["source"]["table"] == "contrato" and criado["before"] is None
    assert alterado["before"]["saldo_devedor"] == Decimal("1000.00")  # REPLICA IDENTITY FULL
    assert alterado["after"]["saldo_devedor"] == Decimal("950.00")
    assert removido["after"] is None
    assert removido["before"]["valor_principal"] == Decimal("1000.00")  # before completo

    # `cliente` não tem REPLICA IDENTITY FULL: na remoção, o before só traz a chave.
    esperar_ate(lambda: len(_por_chave(_mensagens(captura, "cdc.core.cliente"), cliente_id)) >= 3,
                timeout_s=60)
    cliente = _por_chave(_mensagens(captura, "cdc.core.cliente"), cliente_id)
    remocao = next(m for m in cliente if m and m["op"] == "d")
    assert remocao["before"]["cliente_id"] == cliente_id
    # Sem o estado anterior no WAL, o Debezium preenche as colunas obrigatórias com o valor
    # padrão do tipo ('' em texto): o dado real da linha não vem.
    assert remocao["before"]["nome"] in (None, "")
    assert remocao["before"]["nome"] != "Pessoa Teste"
    assert cliente[-1] is None  # marca de remoção


def test_decimal_exato_no_limite(captura):
    cliente_id, *_ = _linhas_core(captura.dsn_admin)
    for valor in (Decimal("9999999999.99"), Decimal("0.01"), Decimal("1234.56")):
        executar_sql(captura.dsn_admin,
                     "UPDATE core.cliente SET renda_mensal = %s WHERE cliente_id = %s",
                     valor, cliente_id)

    def recebidos():
        return [m["after"]["renda_mensal"]
                for m in _por_chave(_mensagens(captura, "cdc.core.cliente"), cliente_id)
                if m and m["op"] == "u"]

    esperar_ate(lambda: len(recebidos()) >= 3, timeout_s=60)
    assert recebidos()[-3:] == [Decimal("9999999999.99"), Decimal("0.01"), Decimal("1234.56")]
    assert all(isinstance(v, Decimal) for v in recebidos())


def test_before_completo_em_contrato_e_parcela(captura):
    _, _, contrato_id, parcela_id = _linhas_core(captura.dsn_admin)
    executar_sql(captura.dsn_admin,
                 "UPDATE core.contrato SET saldo_devedor = saldo_devedor - 1 "
                 "WHERE contrato_id = %s", contrato_id)
    executar_sql(captura.dsn_admin,
                 "UPDATE core.parcela SET valor_pago = 10.00 WHERE parcela_id = %s", parcela_id)
    for tabela, chave in (("contrato", contrato_id), ("parcela", parcela_id)):
        topico = f"cdc.core.{tabela}"
        esperar_ate(lambda t=topico, c=chave: any(
            m and m["op"] == "u" for m in _por_chave(_mensagens(captura, t), c)), timeout_s=60)
        alteracao = next(m for m in _por_chave(_mensagens(captura, topico), chave)
                         if m and m["op"] == "u")
        colunas_nao_nulas = {
            c for (c,) in executar_sql(
                captura.dsn_admin,
                "SELECT column_name FROM information_schema.columns WHERE table_schema = 'core' "
                "AND table_name = %s AND is_nullable = 'NO'", tabela)
        }
        assert colunas_nao_nulas <= set(alteracao["before"])
        assert all(alteracao["before"][c] is not None for c in colunas_nao_nulas), tabela


def test_sonda_de_latencia_ponta_a_ponta(captura):
    """A sonda grava com o papel `simulador` (só INSERT) e mede a chegada ao tópico."""
    from connect.latencia import medir

    resultado = medir(captura.dsn_simulador, duracao_s=10, intervalo_s=0.5,
                      bootstrap=captura.bootstrap, registro=captura.registro)
    assert resultado["amostras"] >= 15
    assert resultado["perdidas"] == 0
    assert resultado["p95_ms"] is not None


def test_latencia_do_painel_concorda_com_a_medicao_direta(captura):
    """O `monitor-saude` e `make latencia` medem ao mesmo tempo, cada um com as suas sondas e o seu
    leitor. Os dois p95 ficam a até 100 ms um do outro, ou a 10%, o que for maior."""
    from connect.latencia import medir

    direta: dict = {}
    medicao = threading.Thread(daemon=True, target=lambda: direta.update(medir(
        captura.dsn_simulador, duracao_s=60, intervalo_s=0.5, bootstrap=captura.bootstrap,
        registro=captura.registro)))
    monitor = LatenciaDaCaptura(captura.dsn_simulador, captura.bootstrap, captura.registro)
    try:
        monitor()  # sobe o leitor antes da janela
        medicao.start()
        while medicao.is_alive():
            amostras = monitor()
            time.sleep(0.5)
    finally:
        if monitor._leitor is not None:
            monitor._leitor.parar.set()
    assert direta["amostras"] >= 60 and direta["perdidas"] == 0
    [painel_ms] = [a.valor * 1000 for a in amostras if a.rotulos == ("0.95",)]
    print(f"RESULTADO captura_p95 direta={direta['p95_ms']:.0f} ms painel={painel_ms:.0f} ms "
          f"amostras={direta['amostras']}")
    assert abs(painel_ms - direta["p95_ms"]) <= max(100, 0.1 * direta["p95_ms"])


def _criar_topicos_prefixo(pilha, prefixo: str) -> list[str]:
    from confluent_kafka.admin import AdminClient

    from connect.topicos import Topico, sincronizar

    nomes = [f"{prefixo}.core.{t}" for t in TABELAS] + [f"{prefixo}.monitoramento.sonda_latencia"]
    sincronizar(AdminClient({"bootstrap.servers": pilha.bootstrap}),
                [Topico(n, 1, 86_400_000, "delete", True) for n in nomes])
    return nomes


def test_retrato_com_escritas_e_queda_no_meio(captura):
    """Um segundo conector (prefixo próprio) faz um retrato com o simulador gravando e o Connect
    morto no meio; depois de estabilizar, o estado reconstruído bate com o banco."""
    prefixo, nome, slot = "cdcretrato", "cdc-teste-retrato", "slot_teste_retrato"
    _criar_topicos_prefixo(captura, prefixo)
    api = captura.api()
    config = captura.config_conector(**{
        "topic.prefix": prefixo, "slot.name": slot, "heartbeat.interval.ms": "0",
        "snapshot.fetch.size": "500", "max.batch.size": "256",
    })
    config.pop("heartbeat.action.query")
    simulador = simular_ao_vivo(captura, duracao_s=40)
    api.configurar(config, nome)
    time.sleep(5)
    captura.reiniciar("connect", brusco=True, pausa_s=5)
    api.esperar_rodando(nome, timeout_s=300)
    api.esperar_rodando()  # o conector principal também volta
    simulador.join(120)
    from connect.reconciliar import comparar, somar_banco

    topicos = [f"{prefixo}.core.{t}" for t in TABELAS]
    ultimo: dict = {}

    def bate() -> bool:
        # Sem batimento neste conector: espera os tópicos alcançarem o banco parado.
        estado = {t: EstadoTabela(t) for t in TABELAS}
        for nome_topico, chave, valor in ler_topicos(topicos, captura.bootstrap,
                                                     captura.registro):
            evento = evento_de(nome_topico, chave, valor)
            estado[evento.tabela].aplicar(evento)
        ultimo.update(comparar(estado, somar_banco(captura.dsn_debezium), None))
        return ultimo["ok"]

    try:
        esperar_ate(bate, timeout_s=180, passo_s=10)
    except TimeoutError:
        _sem_diferenca(ultimo)
    api.remover(nome)
    api.esperar_removido(nome)
    slot_mod.remover(captura.dsn_debezium, slot=slot)


def test_senha_errada_falha_sem_vazar_segredo(captura):
    api = captura.api()
    nome = "cdc-teste-senha"
    config = captura.config_conector(**{
        "topic.prefix": "cdcsenha", "slot.name": "slot_teste_senha",
        "database.password": "senha-errada-123",
    })
    from connect.connect_api import ErroConnect

    try:
        # O Connect valida a conexão já no registro: a senha errada é recusada na hora (400).
        # Se uma versão futura aceitar o registro, a falha tem de aparecer no estado.
        try:
            api.configurar(config, nome)
        except ErroConnect as erro:
            motivo = str(erro)
        else:
            def falhou():
                estado = api.estado(nome)
                return bool(estado and estado["motivo"])

            esperar_ate(falhou, timeout_s=120)
            motivo = api.estado(nome)["motivo"]
        assert "password authentication failed" in motivo
        assert "senha-errada-123" not in motivo
    finally:
        api.remover(nome)


# ====================================================================== retomada


@pytest.mark.parametrize("brusco", [False, True], ids=["parada_limpa", "queda_brusca"])
def test_conector_derrubado_sem_perda(captura, brusco):
    simulador = simular_ao_vivo(captura, duracao_s=40)
    time.sleep(8)
    captura.reiniciar("connect", brusco=brusco, pausa_s=15)
    captura.api().esperar_rodando(timeout_s=300)
    simulador.join(120)
    _sem_diferenca(_reconciliar(captura))


@pytest.mark.parametrize("servico", ["postgres", "redpanda"])
def test_reinicio_do_banco_e_do_broker_sem_perda(captura, servico):
    simulador = simular_ao_vivo(captura, duracao_s=40)
    time.sleep(8)
    captura.reiniciar(servico, pausa_s=5)
    captura.api().esperar_rodando(timeout_s=300)
    simulador.join(180)
    _sem_diferenca(_reconciliar(captura))


def test_batimento_avanca_o_slot_com_wal_de_outro_banco(captura):
    """Reproduz o Azure: WAL gerado por outro banco do servidor, tabelas capturadas paradas."""
    outro = f"outro_{uuid.uuid4().hex[:6]}"
    executar_sql(captura.dsn_admin, f"CREATE DATABASE {outro}")
    from db.tests.fixtures import trocar_banco

    dsn_outro = trocar_banco(captura.dsn_admin, outro)
    executar_sql(dsn_outro, "CREATE TABLE ruido (id BIGSERIAL PRIMARY KEY, carga TEXT)")
    (inicio,) = executar_sql(captura.dsn_admin, "SELECT pg_current_wal_lsn()::text")[0]
    fim_ruido = time.monotonic() + 60
    while time.monotonic() < fim_ruido:
        executar_sql(dsn_outro, "INSERT INTO ruido (carga) SELECT repeat('x', 1000) "
                                "FROM generate_series(1, 2000)")
        time.sleep(0.5)
    (gerado,) = executar_sql(
        captura.dsn_admin, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), %s::pg_lsn)", inicio)[0]
    time.sleep(25)  # dois batimentos + flush das posições
    (avancou,) = executar_sql(
        captura.dsn_admin,
        "SELECT pg_wal_lsn_diff(confirmed_flush_lsn, %s::pg_lsn) > 0 FROM pg_replication_slots "
        "WHERE slot_name = %s", inicio, slot_mod.SLOT)[0]
    assert avancou, "o batimento não fez o slot confirmar WAL novo (aplicar o plano B do batimento)"
    retido = slot_mod.medir(captura.dsn_debezium).retido_bytes
    assert retido < gerado / 2, f"slot retém {retido} bytes de {gerado} gerados"
    executar_sql(captura.dsn_admin, f"DROP DATABASE {outro} WITH (FORCE)")


def test_down_e_sobra_de_slot_refazem_o_retrato(captura, monkeypatch):
    from confluent_kafka.admin import AdminClient

    from connect import operar

    api = captura.api()
    assert operar.down(api, captura.dsn_debezium) == 0
    assert not api.existe()
    assert not slot_mod.medir(captura.dsn_debezium).existe

    # Sobra de sessão anterior: slot inativo sem conector registrado.
    executar_sql(captura.dsn_debezium,
                 "SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", slot_mod.SLOT)
    assert operar.up(
        api, captura.dsn_debezium, esperar=False, config=captura.config_conector(),
        admin=AdminClient({"bootstrap.servers": captura.bootstrap}),
        registro_url=captura.registro, metricas_url=captura.metricas_url,
    ) == 0
    esperar_retrato(captura)
    assert slot_mod.medir(captura.dsn_debezium).ativo
    # O retrato novo repete as chaves (contadas como repetidos), e o estado continua igual.
    relatorio = _reconciliar(captura)
    _sem_diferenca(relatorio)
    assert sum(t["repetidos"] for t in relatorio["tabelas"]) > 0


# ====================================================================== evolução do schema


def test_v008_com_conector_ligado_gera_versao_nova(captura):
    from contracts.registro import Registro
    from db.migrar import migrar

    registro = Registro(captura.registro)
    subject = "cdc.core.proposta-value"
    antes = registro.versoes(subject)
    simulador = simular_ao_vivo(captura, duracao_s=40)
    time.sleep(8)
    assert migrar(captura.dsn_admin) == [8]
    esperar_ate(lambda: len(registro.versoes(subject)) == len(antes) + 1, timeout_s=120)
    campos = {c["name"]: c for c in registro.ultimo(subject)["fields"]}
    # O registro `Value` é definido no `before`; o `after` só o referencia pelo nome.
    valor = next(t for t in campos["before"]["type"] if isinstance(t, dict))
    depois = {c["name"]: c for c in valor["fields"]}
    assert "versao_politica" in depois
    assert depois["versao_politica"]["type"][0] == "null"
    simulador.join(120)
    estado = captura.api().estado()
    assert estado["conector"] == "RUNNING" and estado["motivo"] is None
    assert all(t == "RUNNING" for t in estado["tarefas"])
    _sem_diferenca(_reconciliar(captura))


# ====================================================================== queda longa do banco


def _retratos(pilha) -> int:
    return sum(1 for _, _, v in ler_topicos(["cdc.core.contrato"], pilha.bootstrap, pilha.registro)
               if v and v["op"] == "r")


def test_captura_volta_sozinha_de_uma_queda_longa_do_banco(captura):
    """O Postgres some por mais de um minuto com a captura ativa, como no reinício do serviço da
    nuvem. É o bastante para o Debezium desistir: a tarefa fica em falha, e quem a religa é o
    `monitor-saude`. Vem antes do último teste do arquivo, que deixa o conector falho."""
    api = captura.api()
    antes = _retratos(captura)
    simulador = simular_ao_vivo(captura, duracao_s=20)
    time.sleep(8)
    captura.reiniciar("postgres", brusco=True, pausa_s=QUEDA_S)
    # O monitor, como em produção: uma leitura a cada poucos segundos.
    conector = Conector(api)

    def voltou() -> bool:
        conector()
        estado = api.estado()
        return bool(estado["tarefas"]) and set(estado["tarefas"]) == {"RUNNING"}

    esperar_ate(voltou, timeout_s=300, passo_s=5)
    assert conector.reinicios >= 1, "a queda foi curta demais para provar o reinício"
    simulador.join(180)
    relatorio = reconciliar_estado(captura.dsn_debezium, captura.bootstrap, captura.registro,
                                   espera_simulador_s=3)
    assert relatorio["ok"], [t for t in relatorio["tabelas"] if not t["ok"]]
    assert _retratos(captura) == antes, "a captura retoma do slot, sem retrato novo"


# ====================================================================== caso de borda

def test_mudanca_de_tipo_no_banco_derruba_o_conector_de_forma_visivel(captura):
    """Edge case "Contrato incompatível pelo caminho de origem": mudar o tipo de uma coluna
    capturada gera um schema que o registro recusa (BACKWARD); o conector falha e o motivo
    aparece no estado, higienizado. Último teste do arquivo: deixa o conector falho.

    Remover uma coluna, ao contrário, gera versão aceita pelo BACKWARD em tempo de execução: só
    a política do CI (`contracts/checar.py`) barra essa mudança, no PR.
    """
    from contracts.registro import Registro
    from db.migrar import migrar
    from db.tests.fixtures import SENHA_TESTE

    migrar(captura.dsn_admin)  # garante a V008 também quando este teste roda sozinho
    api = captura.api()
    api.esperar_rodando()
    # Primeiro um evento com `versao_politica` ainda texto, para o registro ter essa versão;
    # sem isso, a primeira versão já nasceria com o tipo novo e não haveria conflito.
    executar_sql(captura.dsn_admin,
                 "UPDATE core.proposta SET versao_politica = NULL "
                 "WHERE proposta_id = (SELECT min(proposta_id) FROM core.proposta)")
    registro = Registro(captura.registro)

    def tem_versao_texto() -> bool:
        if not registro.versoes("cdc.core.proposta-value"):
            return False
        campos = {c["name"]: c for c in registro.ultimo("cdc.core.proposta-value")["fields"]}
        valor = next(t for t in campos["before"]["type"] if isinstance(t, dict))
        return any(f["name"] == "versao_politica" for f in valor["fields"])

    esperar_ate(tem_versao_texto, timeout_s=60)
    # `versao_politica` (V008) aceita nulo e está toda nula: a troca de tipo não perde dado.
    executar_sql(captura.dsn_admin,
                 "ALTER TABLE core.proposta ALTER COLUMN versao_politica TYPE INTEGER "
                 "USING versao_politica::integer")
    executar_sql(captura.dsn_admin,
                 "UPDATE core.proposta SET versao_politica = 1 "
                 "WHERE proposta_id = (SELECT min(proposta_id) FROM core.proposta)")

    def falhou():
        estado = api.estado()
        return bool(estado and estado["motivo"])

    esperar_ate(falhou, timeout_s=120)
    estado = api.estado()
    assert "FAILED" in [estado["conector"], *estado["tarefas"]]
    assert "incompatible" in estado["motivo"].lower()
    assert SENHA_TESTE["debezium"] not in estado["motivo"]
