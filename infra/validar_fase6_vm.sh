#!/usr/bin/env bash
# Roteiro de validação da fase 6 (analítico) na VM de validação. Roda dentro do tmux.
# Cada etapa registra em ~/val/progresso.log; a saída de cada comando fica em ~/val/<nome>.log.
#
# Pré-requisito, na máquina local: `make infra-up`, `make env`, `make migrate`,
# `make analitico-segredos` e `make analitico-publicar`, depois `make vm-validacao-up` com
# `HORAS_VM=12` (a VM precisa durar até depois das 9h do dia seguinte). O `.env` da VM precisa de
# `DATABRICKS_HOST`, `DATABRICKS_TOKEN` e da credencial do firewall (bloco gerado pelo `make env`).
#
# Uso (da raiz do repositório):
#   scp -i infra/.vm/chave infra/validar_fase6_vm.sh cp@$(cat infra/.vm/ip):validar.sh
#   infra/validacao_vm.sh ssh 'tmux new-session -d -s val "bash ~/validar.sh <etapa>; exec bash"'
#
# Etapas, na ordem. Não há `tudo`: entre uma e outra o operador confere o resultado.
#   subir      carga histórica, captura, jobs (com o arquivamento), consumo e observabilidade
#   aovivo     2 h ao vivo (cerca de 120 dias simulados) e as partições do histórico conferidas
#   treino     plano das datas e treino com promoção do modelo
#   atrasada   liga a cobrança da carga hoje: o alerta "Carga diária atrasada" deve disparar; o
#              operador segue o runbook (`make carga-status`, `make carga-diaria`) e registra
#   conferir   safra, roll rate e PD; idempotência repetindo o dia; agenda a carga às 05:00
#   madrugada  na manhã seguinte: a carga agendada, o log do cron e a regra fechada
#   testes     suíte completa, com a pilha da sessão derrubada antes
# Acompanhar com `infra/validacao_vm.sh ssh 'tail -f ~/val/progresso.log'`.
set -u
cd ~/CreditPulse || exit 2
export PATH="$HOME/.local/bin:$PATH" PYTHONUTF8=1
EV=docs/evidencias/fase-6
L=~/val
mkdir -p "$L" "$EV"

# A VM não tem `az login`: a leitura do ADLS (DefaultAzureCredential) usa o SP do Flink.
set -a; . ./.env; set +a
export AZURE_CLIENT_ID="$FLINK_SP_CLIENT_ID" AZURE_TENANT_ID="$FLINK_SP_TENANT_ID" \
    AZURE_CLIENT_SECRET="$FLINK_SP_CLIENT_SECRET"

FALHAS=0

p() { echo "$(date -u +%FT%TZ) $*" | tee -a "$L/progresso.log"; }

rodar() {  # rodar <nome> <comando...>: registra início, fim e código de saída
    local nome=$1; shift
    p "inicio $nome"
    "$@" >> "$L/$nome.log" 2>&1
    local rc=$?
    (( rc == 0 )) || FALHAS=$((FALHAS + 1))
    p "fim $nome rc=$rc"
    return $rc
}

exigir() {  # como rodar, mas encerra a etapa na falha: o resto dependeria dela
    rodar "$@" || { p "== etapa interrompida em $1"; exit 1; }
}

esperar_saude() {  # esperar_saude <url> <segundos>
    local fim=$((SECONDS + $2))
    until curl -sf "$1" >/dev/null; do
        (( SECONDS < fim )) || { p "saude_ausente url=$1"; return 1; }
        sleep 3
    done
}

esperar_atraso_zero() {  # esperar_atraso_zero <segundos>: com a fonte parada
    local fim=$((SECONDS + $1))
    until uv run python -m flink.operar status --json 2>/dev/null | python3 -c '
import json, sys
jobs = json.load(sys.stdin)["jobs"]
sys.exit(0 if jobs and all(j["atraso_mensagens"] == 0 for j in jobs) else 1)' 2>/dev/null; do
        (( SECONDS < fim )) || { p "atraso_nao_zerou em $1 s"; return 1; }
        sleep 10
    done
    p "atraso_zero"
}

ultima_data_referencia() {  # a data das notas da última carga concluída (papel api_reader)
    uv run python -c '
import psycopg
from db.conexao import dsn_api
with psycopg.connect(dsn_api()) as c:
    (d,) = c.execute("SELECT data_referencia FROM serving.carga_diaria WHERE status = %s "
                     "ORDER BY concluida_em DESC LIMIT 1", ("concluida",)).fetchone()
print(d.isoformat())'
}

recriar_monitor() {
    docker compose --profile observabilidade up -d --force-recreate monitor-saude
    esperar_saude localhost:9407/health 180
}

etapa=${1:-}

case "$etapa" in
subir)
    p "== carga histórica, captura, jobs, consumo e observabilidade"
    exigir seed make seed
    exigir flink-build make flink-build
    exigir up make up
    esperar_saude localhost:8083/ 300 || exit 1
    exigir cdc-up make cdc-up ESPERAR=1
    exigir streaming-up make streaming-up
    rodar streaming-status make streaming-status
    exigir consumo-build make consumo-build
    exigir consumo-up make consumo-up
    esperar_saude localhost:8000/health 180
    exigir observabilidade-up make observabilidade-up
    esperar_saude localhost:9407/health 180
    rodar carga-status-inicial make carga-status
    ;;
aovivo)
    p "== 2 h ao vivo"
    rodar live make live MAX_MINUTOS=125
    esperar_atraso_zero 900 || exit 1
    # O arquivamento confirma a partição do dia com `_SUCCESS`; a carga só lê dias confirmados.
    rodar arquivo-conferir make arquivo-conferir SAIDA="$EV/arquivo-conferir.json"
    ;;
treino)
    p "== treino do PD"
    exigir treino-plano make treino-pd
    exigir treino make treino-pd CONFIRMAR=1
    rodar carga-status-treino make carga-status
    p "registrar em $EV/treino.md: métricas dos dois modelos, versão e prints do experimento"
    ;;
atrasada)
    p "== carga atrasada de propósito: cobrança a partir de hoje, sem carga hoje"
    hoje=$(TZ=America/Sao_Paulo date +%F)
    sed -i "s/^CARGA_DIARIA_INICIO=.*/CARGA_DIARIA_INICIO=$hoje/" .env
    grep -q '^CARGA_DIARIA_INICIO=' .env || echo "CARGA_DIARIA_INICIO=$hoje" >> .env
    set -a; . ./.env; set +a
    exigir monitor-recriado recriar_monitor
    rodar regras-antes make carga-status
    p "em até 5 min o alerta 'Carga diária atrasada' dispara: print e histórico no Grafana"
    p "seguir docs/runbook.md#carga-diaria-atrasada e registrar em $EV/carga-atrasada.md"
    ;;
conferir)
    p "== conferências da carga, idempotência e agenda"
    rodar safra-conferir make safra-conferir SAIDA="$EV/safra-conferir.json"
    rodar roll-rate-conferir make roll-rate-conferir SAIDA="$EV/roll-rate-conferir.json"
    rodar pd-conferir make pd-conferir SAIDA="$EV/pd-conferir.json"
    # Os retratos têm os dados das tabelas diárias: ficam em ~/val, só a comparação vai às
    # evidências.
    rm -f "$L"/analitico-*.json
    dia=$(ultima_data_referencia) || { p "sem carga concluída para repetir"; exit 1; }
    exigir retrato-antes make analitico-retrato SAIDA="$L/analitico-antes.json"
    exigir repetir-dia make carga-diaria FORCAR="$dia"
    exigir retrato-depois make analitico-retrato SAIDA="$L/analitico-depois.json"
    rodar comparar make analitico-comparar A="$L/analitico-antes.json" \
        B="$L/analitico-depois.json" SAIDA="$EV/idempotencia.json"
    exigir agendar make carga-agendar HORA=05:00
    rodar crontab crontab -l
    ;;
madrugada)
    p "== a carga agendada da madrugada"
    rodar carga-status-madrugada make carga-status
    rodar crontab-madrugada crontab -l
    rodar log-cron tail -n 200 "$L/carga-diaria.log"
    p "registrar em $EV/carga-agendada.md: conclusão antes das 8h e o tempo com a regra aberta"
    ;;
testes)
    p "== suíte completa"
    rodar desagendar make carga-desagendar
    rodar down-final make down
    rodar ruff uv run ruff check .
    rodar bundle make analitico-conferir-bundle
    # Sem contêiner, os dois cabem juntos; os de integração medem tempos e rodam sozinhos.
    rodar unitarios uv run pytest -m "not integracao" &
    rodar mvn docker run --rm -v "$PWD:/src" -w /src/flink maven:3.9-eclipse-temurin-17 \
        mvn -B verify &
    wait
    # shellcheck disable=SC2086  # PARTES: vazio roda todas
    rodar integracao uv run python -m infra.testar_integracao ${PARTES:-}
    ;;
*)
    sed -n '2,24p' "${BASH_SOURCE[0]}"
    exit 2
    ;;
esac

p "== etapa concluída ($etapa); confira os rc no progresso"
(( FALHAS == 0 ))
