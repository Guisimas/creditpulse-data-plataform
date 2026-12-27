#!/usr/bin/env bash
# Roteiro de validação da fase 4 (consumo) na VM de validação. Roda dentro do tmux.
# Cada etapa registra em ~/val/progresso.log; a saída de cada comando fica em ~/val/<etapa>.log.
#
# Pré-requisito, na máquina local: `make infra-up`, `make env`, `make migrate` e
# `make funcao-publicar`, depois `make vm-validacao-up` (ou `infra/validacao_vm.sh copiar`).
#
# Uso (da raiz do repositório):
#   scp -i infra/.vm/chave infra/validar_fase4_vm.sh cp@$(cat infra/.vm/ip):validar.sh
#   infra/validacao_vm.sh ssh 'tmux new-session -d -s val "bash ~/validar.sh <etapa>; exec bash"'
# Etapas: integracao (teste do caminho de alertas, antes da pilha), subir (carga histórica,
# captura, jobs e consumo), aovivo (60 min ao vivo com carga na API, reinícios do relay e
# reentregas), entrega (tempo de entrega e invariantes), pd, testes (suíte completa) e tudo.
# Acompanhar com `infra/validacao_vm.sh ssh 'tail -f ~/val/progresso.log'`.
set -u
cd ~/CreditPulse
export PATH="$HOME/.local/bin:$PATH" PYTHONUTF8=1
EV=docs/evidencias/fase-4
L=~/val
mkdir -p "$L" "$EV"

set -a; . ./.env; set +a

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

esperar_saude() {  # esperar_saude <url> <segundos>
    local fim=$((SECONDS + $2))
    until curl -sf "$1" >/dev/null; do
        (( SECONDS < fim )) || { p "saude_ausente url=$1"; return 1; }
        sleep 3
    done
}

# Reinicia o relay logo depois que um alerta de faixa de atraso entra no buffer (fechamento de
# dia em andamento), para o resumo ser remontado depois do reinício.
reiniciar_relay_no_fechamento() {
    local n=$1 fim=$((SECONDS + 900))
    while (( SECONDS < fim )); do
        if docker compose --profile consumo logs --since 5s alert-relay 2>/dev/null \
            | grep -q '"alerta_em_buffer"'; then
            p "reinicio_relay n=$n (alerta em buffer)"
            docker compose --profile consumo restart alert-relay >> "$L/reinicios.log" 2>&1
            esperar_saude localhost:9406/health 120
            return 0
        fi
        sleep 1
    done
    p "reinicio_relay n=$n sem fechamento em 15 min"
    return 1
}

# Reentrega 10 alertas já enviados: a Function precisa ignorar cada um (duplicata_ignorada).
reentregar_enviados() {
    local ids
    ids=$(uv run python -c '
from psycopg import connect
from db.conexao import dsn_admin_serving
with connect(dsn_admin_serving()) as c:
    for (i,) in c.execute("SELECT alerta_id FROM serving.alerta WHERE status_envio = %s "
                          "AND tipo <> %s ORDER BY enviado_em LIMIT 10", ("enviado", "FAIXA_ATRASO")):
        print(i)
' 2>> "$L/reentrega.log")
    p "reentrega qtd=$(echo "$ids" | grep -c .)"
    echo "$ids" > "$L/reentrega-ids.txt"
    for id in $ids; do
        rodar reentrega uv run python -m alert_relay.reenviar --alerta "$id" --forcar-teste
    done
}

etapa=${1:-tudo}

if [[ $etapa == tudo || $etapa == integracao ]]; then
    p "== passo 1a: integração do caminho de alertas (pilha descartável)"
    rodar integracao uv run pytest alert_relay/tests/test_integracao_alertas.py -v
fi

if [[ $etapa == tudo || $etapa == subir ]]; then
    p "== passo 0: carga histórica, captura, jobs e consumo"
    rodar seed make seed
    rodar flink-build make flink-build
    rodar up make up
    esperar_connect
    rodar cdc-up make cdc-up ESPERAR=1
    rodar streaming-up make streaming-up
    rodar streaming-status make streaming-status
    rodar consumo-build make consumo-build
    rodar consumo-up make consumo-up
    esperar_saude localhost:8000/health 180 && curl -s localhost:8000/health > "$EV/api-saude.json"
    esperar_saude localhost:9406/health 180
    docker compose --profile consumo logs alert-relay 2>&1 | grep -m1 relay_pronto \
        >> "$L/progresso.log"
fi

if [[ $etapa == tudo || $etapa == aovivo ]]; then
    p "== passos 2 a 4: 60 min ao vivo"
    rodar live make live MAX_MINUTOS=60 &
    rodar memoria make memoria DURACAO_MIN_MEMORIA=60 SAIDA="$EV/memoria.json" &
    sleep 600
    rodar api-carga make api-carga SAIDA="$EV/api-carga.json"
    for n in 1 2 3; do
        reiniciar_relay_no_fechamento "$n"
        sleep 180
    done
    reentregar_enviados
    wait
    p "fim da janela ao vivo"
    curl -s -o /dev/null -w "sem_chave=%{http_code}\n" localhost:8000/v1/carteira \
        >> "$EV/api-401.txt"
    curl -s -o /dev/null -w "chave_errada=%{http_code}\n" -H "X-API-Key: errada" \
        localhost:8000/v1/carteira >> "$EV/api-401.txt"
fi

if [[ $etapa == tudo || $etapa == entrega ]]; then
    p "== passo 2b: tempo de entrega (2 min sem alerta novo)"
    sleep 150
    rodar entrega make alertas-entrega SAIDA="$EV/alertas-entrega.json"
fi

if [[ $etapa == tudo || $etapa == pd ]]; then
    p "== passo 6: PD vazio"
    rodar pd uv run python -c '
from psycopg import connect
from db.conexao import dsn_admin_serving
with connect(dsn_admin_serving()) as c:
    cols = c.execute("SELECT column_name, data_type, is_nullable FROM information_schema.columns "
                     "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
                     ("serving", "pd_contrato")).fetchall()
    for col in cols:
        print(*col, sep=" | ")
    print("linhas =", c.execute("SELECT count(*) FROM serving.pd_contrato").fetchone()[0])
'
    cp "$L/pd.log" "$EV/pd-estrutura.txt"
fi

if [[ $etapa == tudo || $etapa == testes ]]; then
    p "== passo 1b: suíte completa (pilha da sessão derrubada antes)"
    rodar down-final make down
    rodar ruff uv run ruff check .
    rodar pytest uv run pytest
    rodar mvn docker run --rm -v "$PWD:/src" -w /src/flink maven:3.9-eclipse-temurin-17 mvn -B verify
fi

p "== roteiro concluído ($etapa)"
