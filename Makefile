# Alvos do CreditPulse. Cada alvo chama um módulo Python, o Terraform ou o Docker Compose, para
# funcionar igual no Windows (Git Bash) e no Linux. Referência: README.md.

-include .env
export
export PYTHONUTF8 := 1

PY := uv run python -m
TF_RAIZES := infra/bootstrap infra/terraform spikes/terraform
GITLEAKS := MSYS_NO_PATHCONV=1 docker run --rm -v "$(CURDIR):/repo" -w /repo ghcr.io/gitleaks/gitleaks:v8.28.0

# Fase 2
ATE ?=
ESPERAR ?=
RETRATO ?=
SAIDA ?=
DURACAO_MIN ?= 30
INTERVALO_S ?= 2

# Fase 1
LIMPAR ?=
RITMO ?=
MAX_MINUTOS ?=

# Fase 0
MOTIVO ?= sonda-banco
COBERTO ?=
CAPTURA ?=
RESULTADO ?=
CONTA_VERIFICADA ?= nao
PAUSA_S ?= 300
DURACAO_S ?= 1800

.PHONY: bootstrap infra-up infra-down env migrate migrate-status seed live up down lint test \
	cdc-up cdc-status cdc-down slot slot-remover topicos reconciliar latencia \
	contratos-checar contratos-registrar contratos-exportar contratos-conferir \
	segredos spike-infra-up spike-acesso-amplo-on spike-acesso-amplo-off spike-excecao-privilegio \
	spike-limpar-credenciais spike-infra-down-banco spike-infra-down spike-infra-check \
	secrets-spike seed-spike spike-p3 spike-sonda spike-v1 spike-v2 spike-v3 spike-v4 \
	spike-higienizar spike-adr

## ---------------------------------------------------------------- Fase 1: infraestrutura
bootstrap:
	$(PY) infra.operar bootstrap

infra-up:
	$(PY) infra.operar up

infra-down:
	$(PY) infra.operar down

env:
	$(PY) infra.operar env

## ---------------------------------------------------------------- Fase 1: banco
migrate:
	$(PY) db.migrar $(if $(ATE),--ate $(ATE),)
	$(PY) db.papeis

migrate-status:
	$(PY) db.migrar --status

## ---------------------------------------------------------------- Fase 1: simulador
seed:
	docker compose --profile simulador run --rm --build simulator seed $(if $(LIMPAR),--limpar,)

live:
	docker compose --profile simulador run --rm --build simulator live \
		$(if $(RITMO),--ritmo $(RITMO),) $(if $(MAX_MINUTOS),--max-minutos $(MAX_MINUTOS),)

## ---------------------------------------------------------------- Stack local
up:
	docker compose up -d --build

# Fase 2: remove o conector e o slot antes de derrubar a stack (política de sessão; research
# C3). Uma falha na remoção do slot só avisa (`make slot-remover` depois).
down:
	-$(PY) connect.operar down --tolerante
	docker compose down

## ---------------------------------------------------------------- Fase 2: captura
cdc-up:
	$(PY) connect.operar up $(if $(ESPERAR),--esperar-retrato,)

cdc-status:
	$(PY) connect.operar status

cdc-down:
	$(PY) connect.operar down

slot:
	$(PY) connect.operar slot

slot-remover:
	$(PY) connect.operar slot --remover

topicos:
	$(PY) connect.topicos

reconciliar:
	$(PY) connect.reconciliar $(if $(RETRATO),--retrato,) $(if $(SAIDA),--saida $(SAIDA),)

latencia:
	$(PY) connect.latencia --duracao-min $(DURACAO_MIN) --intervalo-s $(INTERVALO_S) \
		$(if $(SAIDA),--saida $(SAIDA),)

## ---------------------------------------------------------------- Fase 2: contratos
contratos-checar:
	$(PY) contracts checar --base origin/main

contratos-registrar:
	$(PY) contracts registrar

contratos-exportar:
	$(PY) contracts exportar

contratos-conferir:
	$(PY) contracts conferir

## ---------------------------------------------------------------- Qualidade
lint:
	uv run ruff check .
	@for raiz in $(TF_RAIZES); do terraform -chdir=$$raiz fmt -check -recursive || exit 1; done

test: lint
	uv run pytest
	@for raiz in $(TF_RAIZES); do \
		terraform -chdir=$$raiz init -backend=false -input=false > /dev/null && \
		terraform -chdir=$$raiz test || exit 1; \
	done

segredos:
	$(GITLEAKS) dir /repo --config /repo/.gitleaks.toml --redact --no-banner
	@if [ -d infra/logs ]; then \
		$(GITLEAKS) dir /repo/infra/logs --config /repo/.gitleaks.toml --redact --no-banner; fi

## ---------------------------------------------------------------- Fase 0 (spikes/)
spike-infra-up:
	$(PY) spikes.infra up

spike-acesso-amplo-on:
	$(PY) spikes.infra acesso-amplo-on --motivo $(MOTIVO)

spike-acesso-amplo-off:
	$(PY) spikes.infra acesso-amplo-off

spike-infra-down-banco:
	$(PY) spikes.infra down-banco

spike-infra-down:
	$(PY) spikes.infra down

spike-infra-check:
	$(PY) spikes.infra_check

spike-limpar-credenciais:
	$(PY) spikes.limpar_credenciais

spike-excecao-privilegio:
	$(PY) spikes.verificacoes.excecao

secrets-spike:
	$(PY) spikes.segredos
	$(PY) spikes.gerar_sas

seed-spike:
	$(PY) spikes.seed

spike-p3:
	$(PY) spikes.verificacoes.p3 --coberto "$(COBERTO)" --captura "$(CAPTURA)"

spike-sonda:
	$(PY) spikes.verificacoes.v1 sonda --conta-verificada $(CONTA_VERIFICADA) --resultado "$(RESULTADO)"

spike-v1:
	$(PY) spikes.verificacoes.v1 escrita --resultado "$(RESULTADO)"

spike-v2:
	$(PY) spikes.verificacoes.v2 --resultado "$(RESULTADO)"

spike-v3:
	$(PY) spikes.verificacoes.v3 --pausa-s $(PAUSA_S)

spike-v4:
	$(PY) spikes.verificacoes.v4 --duracao-s $(DURACAO_S)

spike-higienizar:
	$(PY) spikes.higienizar

spike-adr:
	$(PY) spikes.gerar_adr
