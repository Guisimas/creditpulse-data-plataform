#!/usr/bin/env bash
# VM temporária para a validação na nuvem (ADR 012, decisão 9).
#
# A stack local de uma fase pode não caber na máquina de desenvolvimento. Este roteiro cria uma VM
# Linux de 16 GB na mesma região do banco (a latência medida fica realista), copia o repositório e
# o .env, e libera o IP da VM no firewall do Postgres e do storage. No fim, `apagar` remove a VM,
# o resource group dela e as regras de firewall. Parada, a VM ainda cobraria disco e IP (~US$ 40
# por mês, acima do orçamento de US$ 5): o caminho é sempre apagar e recriar.
#
# Rede de segurança contra uma VM esquecida: `criar` programa o desligamento automático para até
# HORAS_VM horas depois (padrão e máximo: 12). Ele para a cobrança da VM, mas não a do disco, do IP
# nem a do Postgres: não substitui o `apagar`.
#
# Uso (da raiz do repositório, com `az login` feito e o ambiente criado por `make infra-up`):
#   infra/validacao_vm.sh criar      # VM, preparação (Docker, make, uv), cópia e firewall
#   infra/validacao_vm.sh ssh [cmd]  # shell ou comando na VM (o repositório fica em ~/CreditPulse)
#   infra/validacao_vm.sh copiar     # recopia o repositório e o .env (depois de uma mudança local)
#   infra/validacao_vm.sh trazer DIR # traz um diretório da VM (ex.: docs/evidencias/fase-3)
#   infra/validacao_vm.sh apagar     # apaga a VM, o resource group e as regras de firewall
#
# Segurança: a chave SSH é gerada em infra/.vm/ (ignorada pelo Git); o SSH só aceita o IP público
# atual do operador; o .env vai por SSH e é apagado junto com a VM. Nenhum segredo neste arquivo.

set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ESTADO="$RAIZ/infra/.vm"
REGIAO="${REGIAO_VM:-brazilsouth}"
GRUPO="rg-creditpulse-validacao"
VM="vm-validacao"
AMBIENTE="rg-creditpulse"
USUARIO="cp"
# Em ordem de preferência; a região às vezes fica sem capacidade de um tamanho (ADR 012).
TAMANHOS="${TAMANHOS_VM:-Standard_D4as_v5 Standard_D4s_v5 Standard_D4s_v4 Standard_D4s_v3 Standard_B4ms}"

HORAS_VM="${HORAS_VM:-12}"

log() { printf '%s\n' "$*" >&2; }

ip_vm() { cat "$ESTADO/ip"; }

ssh_vm() {
    ssh -i "$ESTADO/chave" -o StrictHostKeyChecking=accept-new \
        -o UserKnownHostsFile="$ESTADO/known_hosts" -o ServerAliveInterval=30 \
        "$USUARIO@$(ip_vm)" "$@"
}

meu_ip() {
    local ip
    ip="$(curl -s --max-time 10 https://api.ipify.org)"
    [[ "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || { log "IP público não encontrado"; exit 2; }
    printf '%s' "$ip"
}

programar_desligamento() {  # programar_desligamento <segundos desde a época>
    local hora
    hora="$(date -u -d "@$1" +%H%M)"
    if ! az vm auto-shutdown -g "$GRUPO" -n "$VM" --time "$hora" -o none; then
        log "ERRO: o desligamento automático não foi programado e a VM está LIGADA, cobrando."
        log "Apague agora com: infra/validacao_vm.sh apagar"
        exit 1
    fi
    log "desligamento_programado utc=$(date -u -d "@$1" +%FT%H:%MZ)" \
        "brasilia=$(date -u -d "@$(($1 - 3 * 3600))" +%FT%H:%M)"
}

criar_vm() {
    [[ "$HORAS_VM" =~ ^([1-9]|1[0-2])$ ]] || { log "HORAS_VM precisa ser de 1 a 12"; exit 2; }
    # Contado de antes da criação, para nunca passar de HORAS_VM.
    local desligar_em=$(($(date +%s) + HORAS_VM * 3600))
    mkdir -p "$ESTADO"
    [ -f "$ESTADO/chave" ] || ssh-keygen -q -t ed25519 -N "" -f "$ESTADO/chave" -C validacao
    az group create -n "$GRUPO" -l "$REGIAO" -o none \
        --tags projeto=creditpulse finalidade=validacao-temporaria
    local tamanho
    # Disco Premium P15 (256 GB, ~1.100 IOPS): no StandardSSD de 64 GB (~500 IOPS) a compactação
    # do RocksDB e os checkpoints dos 7 jobs esgotaram o disco, e o job posicao ficou para trás
    # ao vivo (validação de 15/12/2026). Todos os tamanhos da lista aceitam disco Premium.
    for tamanho in $TAMANHOS; do
        log "criando $VM com $tamanho"
        if az vm create -g "$GRUPO" -n "$VM" --size "$tamanho" \
            --image Canonical:ubuntu-24_04-lts:server:latest \
            --storage-sku Premium_LRS --os-disk-size-gb 256 \
            --admin-username "$USUARIO" --ssh-key-values "$ESTADO/chave.pub" \
            --public-ip-sku Standard --nsg-rule NONE -o none 2>"$ESTADO/criar.log"; then
            log "vm_criada tamanho=$tamanho"
            break
        fi
        grep -q SkuNotAvailable "$ESTADO/criar.log" || { cat "$ESTADO/criar.log" >&2; exit 1; }
        log "sem capacidade para $tamanho; tentando o próximo"
    done
    programar_desligamento "$desligar_em"
    az vm show -d -g "$GRUPO" -n "$VM" --query publicIps -o tsv > "$ESTADO/ip"
    local nsg
    nsg="$(az network nsg list -g "$GRUPO" --query "[0].name" -o tsv)"
    az network nsg rule create -g "$GRUPO" --nsg-name "$nsg" -n ssh-operador --priority 100 \
        --source-address-prefixes "$(meu_ip)" --destination-port-ranges 22 \
        --access Allow --protocol Tcp -o none
}

preparar() {
    ssh_vm 'set -e
        sudo apt-get update -qq >/dev/null
        # O Java 17 é do PySpark nos testes do analítico; a CLI do Databricks valida o bundle.
        sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq make git ca-certificates curl tmux \
            unzip openjdk-17-jre-headless >/dev/null
        command -v databricks >/dev/null || curl -fsSL \
            https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sudo sh >/dev/null
        command -v docker >/dev/null || curl -fsSL https://get.docker.com | sudo sh >/dev/null 2>&1
        sudo usermod -aG docker "$USER"
        command -v ~/.local/bin/uv >/dev/null || curl -LsSf https://astral.sh/uv/install.sh | sh >/dev/null 2>&1
        echo "export PATH=\$HOME/.local/bin:\$PATH" >> ~/.bashrc'
}

copiar() {
    local pacote
    pacote="$(mktemp)"
    # Só os arquivos que existem: um versionado apagado e ainda não commitado fica de fora.
    (cd "$RAIZ" && git ls-files -co --exclude-standard -z \
        | while IFS= read -r -d '' f; do [ -e "$f" ] && printf '%s\0' "$f"; done \
        | tar --null -T - -czf "$pacote")
    scp -q -i "$ESTADO/chave" -o UserKnownHostsFile="$ESTADO/known_hosts" \
        "$pacote" "$USUARIO@$(ip_vm):repo.tgz"
    scp -q -i "$ESTADO/chave" -o UserKnownHostsFile="$ESTADO/known_hosts" \
        "$RAIZ/.env" "$USUARIO@$(ip_vm):env"
    rm -f "$pacote"
    # O .env do Windows vem com CRLF; o make e o bash da VM precisam de LF.
    ssh_vm 'set -e; mkdir -p ~/CreditPulse/docker/ca-extra
        tar -xzf ~/repo.tgz -C ~/CreditPulse && rm ~/repo.tgz
        sed "s/\r$//" ~/env > ~/CreditPulse/.env && rm ~/env && chmod 600 ~/CreditPulse/.env
        cd ~/CreditPulse && ~/.local/bin/uv sync --locked -q'
    # Depois da extração, que cria ~/CreditPulse. Fora do Git (.git/info/exclude), como o .env:
    # o `make segredos` da VM precisa dele.
    if [ -f "$RAIZ/.gitleaks-local.toml" ]; then
        scp -q -i "$ESTADO/chave" -o UserKnownHostsFile="$ESTADO/known_hosts" \
            "$RAIZ/.gitleaks-local.toml" "$USUARIO@$(ip_vm):CreditPulse/.gitleaks-local.toml"
    fi
}

liberar_firewall() {
    local ip pg st
    ip="$(ip_vm)"
    pg="$(az postgres flexible-server list -g "$AMBIENTE" --query "[0].name" -o tsv)"
    st="$(az storage account list -g "$AMBIENTE" --query "[?starts_with(name,'stcpdl')].name | [0]" -o tsv)"
    az postgres flexible-server firewall-rule create -g "$AMBIENTE" --server-name "$pg" \
        --name "$VM" --start-ip-address "$ip" --end-ip-address "$ip" -o none
    az storage account network-rule add -g "$AMBIENTE" --account-name "$st" --ip-address "$ip" -o none
    log "firewall_liberado postgres=$pg storage=$st"
}

fechar_firewall() {
    [ -f "$ESTADO/ip" ] || return 0
    az group exists -n "$AMBIENTE" | grep -q true || return 0
    local ip pg st
    ip="$(ip_vm)"
    pg="$(az postgres flexible-server list -g "$AMBIENTE" --query "[0].name" -o tsv)"
    st="$(az storage account list -g "$AMBIENTE" --query "[?starts_with(name,'stcpdl')].name | [0]" -o tsv)"
    [ -n "$pg" ] && az postgres flexible-server firewall-rule delete -g "$AMBIENTE" \
        --server-name "$pg" --name "$VM" --yes -o none 2>/dev/null || true
    [ -n "$st" ] && az storage account network-rule remove -g "$AMBIENTE" --account-name "$st" \
        --ip-address "$ip" -o none 2>/dev/null || true
    log "firewall_fechado"
}

# Regras amplas da carga diária que tenham sobrado (o orquestrador fecha no fim de cada carga).
fechar_regras_da_carga() {
    (cd "$RAIZ" && uv run python -m analitico.orquestrar fechar-sobra) \
        || log "aviso: regras da carga diária não conferidas (credencial do firewall no .env?)"
}

apagar() {
    fechar_regras_da_carga
    fechar_firewall
    if az group exists -n "$GRUPO" | grep -q true; then
        az group delete -n "$GRUPO" --yes
        log "vm_apagada grupo=$GRUPO"
    fi
    rm -rf "$ESTADO"
}

case "${1:-}" in
    criar) criar_vm; preparar; copiar; liberar_firewall; log "pronta: infra/validacao_vm.sh ssh" ;;
    copiar) copiar ;;
    liberar) liberar_firewall ;;
    ssh) shift; ssh_vm "$@" ;;
    trazer)
        [ -n "${2:-}" ] || { log "uso: trazer DIRETORIO"; exit 2; }
        mkdir -p "$RAIZ/$2"
        ssh_vm "cd ~/CreditPulse && tar -czf - '$2'" | (cd "$RAIZ" && tar -xzf -) ;;
    apagar) apagar ;;
    *) sed -n '2,24p' "${BASH_SOURCE[0]}"; exit 2 ;;
esac
