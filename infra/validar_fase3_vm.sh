#!/usr/bin/env bash
# Roteiro de validação da fase 3 (testes, sessões 1 e 2 e segurança) na VM de validação. Roda dentro do tmux.
# Cada etapa registra em ~/val/progresso.log; a saída de cada comando fica em ~/val/<etapa>.log.
#
# Uso (da raiz do repositório, com a VM criada por `make vm-validacao-up`):
#   scp -i infra/.vm/chave infra/validar_fase3_vm.sh cp@$(cat infra/.vm/ip):validar.sh
#   infra/validacao_vm.sh ssh 'tmux new-session -d -s val "bash ~/validar.sh <etapa>; exec bash"'
# Etapas: tudo, sessao1 (retrato, 2 h ao vivo e injeção de falhas), sessao2 (arquivo e segunda
# sessão), seguranca e testes. Acompanhar com `infra/validacao_vm.sh ssh 'tail -f ~/val/progresso.log'`.
set -u
cd ~/CreditPulse
export PATH="$HOME/.local/bin:$PATH" PYTHONUTF8=1
EV=docs/evidencias/fase-3
L=~/val
mkdir -p "$L" "$EV"

# A VM não tem `az login`: a leitura do ADLS (DefaultAzureCredential) usa o SP do Flink.
set -a; . ./.env; set +a
export AZURE_CLIENT_ID="$FLINK_SP_CLIENT_ID" AZURE_TENANT_ID="$FLINK_SP_TENANT_ID" \
    AZURE_CLIENT_SECRET="$FLINK_SP_CLIENT_SECRET"

p() { echo "$(date -u +%FT%TZ) $*" | tee -a "$L/progresso.log"; }

rodar() {  # rodar <nome> <comando...>: registra início, fim e código de saída
    local nome=$1; shift
    p "inicio $nome"
    "$@" >> "$L/$nome.log" 2>&1
    local rc=$?
    p "fim $nome rc=$rc"
    return $rc
}

esperar_connect() { until curl -sf localhost:8083/ >/dev/null; do sleep 5; done; }

reconciliar() {  # espera o atraso zerar (até 900 s por tentativa) e reconcilia
    local saida=$1 t
    for t in 1 2 3 4 5 6; do
        rodar "reconciliar-$(basename "$saida" .json)" make reconciliar-serving SAIDA="$saida" && return 0
        p "reconciliar_tentativa_falhou t=$t saida=$saida"
    done
    return 1
}

status_json() { uv run python -m flink.operar status --json > "$1" 2>> "$L/status.log"; }

subir_sessao() {
    rodar flink-build make flink-build
    rodar up make up
    esperar_connect
    rodar cdc-up make cdc-up ESPERAR=1
    rodar streaming-up make streaming-up
    rodar streaming-status make streaming-status
}

etapa=${1:-tudo}

if [[ $etapa == tudo || $etapa == sessao1 ]]; then
    p "== passo 0/2: sessão 1 (retrato e reconciliação)"
    [[ -n ${PULAR_SUBIDA:-} ]] || subir_sessao
    reconciliar "$EV/reconciliacao-inicio-ao-vivo.json"

    p "== passo 3/4: ao vivo por 2 h, com injeção de falhas aos 60 min"
    rodar live make live MAX_MINUTOS=125 &
    rodar latencia make latencia-e2e SAIDA="$EV/latencia-e2e.json" &
    rodar metricas make metricas-janela SAIDA="$EV/metricas-janela.json" &
    rodar memoria make memoria SAIDA="$EV/memoria.json" &
    sleep 3600
    status_json "$EV/status-antes-injecao.json"
    rodar injetar make injetar-falhas
    rodar conferir-dlq make conferir-dlq SAIDA="$EV/dlq-injecao.json"
    status_json "$EV/status-pos-injecao.json"
    rodar reprocessar-lista make reprocessar-dlq REGRA=DQ-06
    rodar reprocessar make reprocessar-dlq REGRA=DQ-06 CONFIRMAR=1
    wait
    p "fim da janela ao vivo"
    rodar alertas make alertas-conferir SAIDA="$EV/alertas-sessao.json"
    status_json "$EV/status-fim-ao-vivo.json"
fi

if [[ $etapa == tudo || $etapa == sessao2 ]]; then
    p "== passo 5: arquivo e segunda sessão"
    reconciliar "$EV/reconciliacao-sessao1-fim.json"
    rodar arquivo make arquivo-conferir SAIDA="$EV/arquivo-sessao1.json"
    rodar down make down
    subir_sessao
    reconciliar "$EV/reconciliacao-sessao2.json"
fi

if [[ $etapa == tudo || $etapa == seguranca ]]; then
    p "== passo 6: segurança"
    rodar segredos make segredos
    rodar cpf uv run python -c '
from psycopg import connect
from db.conexao import dsn_admin_serving
with connect(dsn_admin_serving()) as c:
    n = c.execute(r"SELECT count(*) FROM serving.alerta WHERE entidade_id ~ %s", (r"\d{11}",)).fetchone()[0]
    t = c.execute("SELECT count(*) FROM serving.alerta").fetchone()[0]
    print(f"cpf_em_claro={n} alertas={t}")
'
fi

if [[ $etapa == tudo || $etapa == testes ]]; then
    p "== passo 1: testes (pilha da sessão derrubada antes)"
    rodar down-final make down
    rodar ruff uv run ruff check .
    rodar pytest uv run pytest
    rodar mvn docker run --rm -v "$PWD:/src" -w /src/flink maven:3.9-eclipse-temurin-17 mvn -B verify
fi

p "== roteiro concluído ($etapa)"
