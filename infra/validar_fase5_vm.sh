#!/usr/bin/env bash
# Roteiro de validação da fase 5 (operação de produção) na VM de validação. Roda dentro do tmux.
# Cada etapa registra em ~/val/progresso.log; a saída de cada comando fica em ~/val/<nome>.log.
#
# Pré-requisito, na máquina local: `make infra-up`, `make env`, `make migrate` e
# `make funcao-publicar`, depois `make vm-validacao-up` (ou `infra/validacao_vm.sh copiar`).
#
# Uso (da raiz do repositório):
#   scp -i infra/.vm/chave infra/validar_fase5_vm.sh cp@$(cat infra/.vm/ip):validar.sh
#   infra/validacao_vm.sh ssh 'tmux new-session -d -s val "bash ~/validar.sh <etapa>; exec bash"'
#
# Etapas, na ordem. Não há `tudo`: entre uma e outra o operador confere o resultado.
#   diagnostico  pagamento isolado e recargas com o código ANTERIOR às correções (sessão curta)
#   subir        carga histórica, captura, jobs, consumo e observabilidade
#   pendencias   pagamento isolado e cinco recargas, com as correções
#   aovivo       2 h ao vivo: latência, carga na API e memória; reconciliação com a fonte parada
#   alertas      provoca os alertas de lag e de DLQ (o do conector é provocado no caso 1 de caos)
#   sessao       recomeça os tópicos e os jobs, sem os eventos injetados, antes do caos
#   caos [N...]  casos de caos; sem número, 1 e 2. No 3, o operador reinicia o Postgres da máquina
#                dele (`make chaos-reiniciar-postgres`) quando o progresso pedir
#   replay       replay por offset, por data e repetido; pede OFFSET=t:p:o e DATA=ISO no ambiente
#   testes       suíte completa, com a pilha da sessão derrubada antes
# Acompanhar com `infra/validacao_vm.sh ssh 'tail -f ~/val/progresso.log'`.
set -u
cd ~/CreditPulse || exit 2
export PATH="$HOME/.local/bin:$PATH" PYTHONUTF8=1
EV=docs/evidencias/fase-5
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

subir_pilha() {
    exigir seed make seed
    exigir flink-build make flink-build
    exigir up make up
    esperar_saude localhost:8083/ 300 || exit 1
    exigir cdc-up make cdc-up ESPERAR=1
    exigir streaming-up make streaming-up
    rodar streaming-status make streaming-status
}

pagamento_isolado() {  # pagamento_isolado <sufixo>
    p "20 min sem tráfego antes do pagamento isolado"
    sleep 1260
    # Estado das conexões do TaskManager com o banco: mostra a retransmissão numa conexão morta.
    sudo nsenter -t "$(docker inspect -f '{{.State.Pid}}' \
        "$(docker compose --profile streaming ps -q taskmanager)")" -n \
        timeout 1500 bash -c 'while :; do date -u +%FT%TZ; ss -tnoi "dport = :5432"; sleep 5; done' \
        > "$L/socket-$1.log" 2>&1 &
    local sonda=$!
    rodar "pagamento-isolado-$1" make pagamento-isolado \
        SAIDA="$EV/pagamento-isolado-$1.json"
    kill "$sonda" 2>/dev/null; wait "$sonda" 2>/dev/null
}

despejo() {  # heap dump do TaskManager em ~/val: tem dados e senhas em memória, nunca sai da VM
    local tm
    tm=$(docker compose --profile streaming ps -q taskmanager)
    rodar "despejo-$1" uv run python -c "
from flink import recarga
print(recarga.jcmd('GC.heap_dump', '/tmp/carga-$1.hprof'))" \
        && docker cp "$tm:/tmp/carga-$1.hprof" "$L/" \
        && docker exec -u 0 "$tm" rm "/tmp/carga-$1.hprof"
}

etapa=${1:-}

case "$etapa" in
diagnostico)
    p "== diagnóstico, com os jobs anteriores às correções"
    subir_pilha
    rodar live make live MAX_MINUTOS=5
    esperar_atraso_zero 600 || exit 1
    pagamento_isolado antes
    # A 1ª carga é a que está no ar. O processo pode cair na 3ª: isso é o resultado esperado.
    despejo 1
    rodar metaspace-antes-1 make recarregar-jobs VEZES=1 SAIDA="$EV/metaspace-antes-1.json"
    despejo 2
    rodar metaspace-antes make recarregar-jobs VEZES=4 SAIDA="$EV/metaspace-antes.json"
    p "analisar $L/*.hprof aqui mesmo e apagar antes de remover a VM"
    ;;
subir)
    p "== carga histórica, captura, jobs, consumo e observabilidade"
    subir_pilha
    exigir consumo-build make consumo-build
    exigir consumo-up make consumo-up
    esperar_saude localhost:8000/health 180
    esperar_saude localhost:9406/health 180
    exigir observabilidade-up make observabilidade-up
    esperar_saude localhost:9407/health 180
    ;;
pendencias)
    p "== pendências: pagamento isolado e recargas"
    esperar_atraso_zero 600 || exit 1
    pagamento_isolado depois
    rodar metaspace-depois make recarregar-jobs VEZES=5 SAIDA="$EV/metaspace-depois.json"
    ;;
aovivo)
    p "== 2 h ao vivo"
    rodar live make live MAX_MINUTOS=125 &
    sleep 60
    rodar latencia-e2e make latencia-e2e SAIDA="$EV/latencia-e2e.json" &
    rodar api-carga make api-carga MINUTOS_CARGA=120 RPS=2 SAIDA="$EV/api-carga.json" &
    rodar memoria make memoria SAIDA="$EV/memoria.json" &
    wait
    esperar_atraso_zero 600 || exit 1
    rodar reconciliar-serving make reconciliar-serving SAIDA="$EV/reconciliacao-serving.json"
    ;;
alertas)
    p "== alertas de lag e de DLQ, com a fonte ativa"
    rodar live make live MAX_MINUTOS=40 &
    sleep 300
    rodar parar-velocity uv run python -c '
from flink import operar
f = operar.Flink()
caminho = f.parar_com_savepoint(operar.ativos(f)["velocity"]["jid"])
operar.gravar_savepoints({**operar.ler_savepoints(), "velocity": caminho})'
    p "velocity parado: o alerta lag_alto deve disparar depois de 5 min acima do limite"
    sleep 720
    rodar voltar-velocity make streaming-up JOBS=velocity
    sleep 180
    rodar injetar-falhas make injetar-falhas TAXA_PCT=2 DURACAO_MIN=6
    p "o alerta dlq_alta deve normalizar em até 5 min"
    wait
    ;;
sessao)
    # A injeção da etapa `alertas` deixa na captura eventos sem par no banco, que o caos acusaria.
    p "== sessão nova: tópicos e estado do zero, com os dados do banco"
    rodar down make down
    exigir up make up
    esperar_saude localhost:8083/ 300 || exit 1
    exigir cdc-up make cdc-up ESPERAR=1
    exigir streaming-up make streaming-up
    exigir consumo-up make consumo-up
    esperar_saude localhost:9406/health 180
    exigir observabilidade-up make observabilidade-up
    esperar_saude localhost:9407/health 180
    esperar_atraso_zero 900 || exit 1
    ;;
caos)
    shift
    for caso in "${@:-1 2}"; do
        for n in $caso; do
            [[ $n == 3 ]] && p "caso 3: quando ~/val/caos-3.log mostrar aguardando_reinicio, rodar na máquina do operador: make chaos-reiniciar-postgres"
            rodar "caos-$n" make chaos CASO="$n"
        done
    done
    ;;
replay)
    [[ -n "${OFFSET:-}" && -n "${DATA:-}" ]] || {
        p "replay pede OFFSET=t:p:o e DATA=ISO; os pontos disponíveis:"
        make replay-pontos; exit 2; }
    esperar_atraso_zero 600 || exit 1
    # Os retratos têm os dados do serving: ficam em ~/val, só a comparação vai às evidências.
    rm -f "$L"/retrato-*.json
    offset=$OFFSET; data=$DATA; unset OFFSET DATA
    exigir retrato-antes make serving-retrato SAIDA="$L/retrato-antes.json"
    for caso in offset data repetido; do
        ponto=(OFFSET="$offset")
        [[ $caso == data ]] && ponto=(DATA="$data")
        exigir "replay-$caso" make replay "${ponto[@]}" CONFIRMAR=1
        exigir "retrato-$caso" make serving-retrato SAIDA="$L/retrato-$caso.json"
        rodar "comparar-$caso" make serving-comparar A="$L/retrato-antes.json" \
            B="$L/retrato-$caso.json" SAIDA="$EV/replay-$caso.json"
    done
    ;;
testes)
    p "== suíte completa"
    rodar down-final make down
    rodar ruff uv run ruff check .
    # Sem contêiner, os dois cabem juntos; os de integração medem tempos e rodam sozinhos.
    rodar unitarios uv run pytest -m "not integracao" &
    rodar mvn docker run --rm -v "$PWD:/src" -w /src/flink maven:3.9-eclipse-temurin-17 \
        mvn -B verify &
    wait
    # shellcheck disable=SC2086  # PARTES: vazio roda todas
    rodar integracao uv run python -m infra.testar_integracao ${PARTES:-}
    ;;
*)
    sed -n '2,25p' "${BASH_SOURCE[0]}"
    exit 2
    ;;
esac

p "== etapa concluída ($etapa); confira os rc no progresso"
(( FALHAS == 0 ))
