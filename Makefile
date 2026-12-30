# Alvos do CreditPulse. Cada alvo chama um módulo Python, o Terraform ou o Docker Compose, para
# funcionar igual no Windows (Git Bash) e no Linux. Referência: README.md.

-include .env
export
export PYTHONUTF8 := 1

PY := uv run python -m
TF_RAIZES := infra/bootstrap infra/terraform spikes/terraform
GITLEAKS := MSYS_NO_PATHCONV=1 docker run --rm -v "$(CURDIR):/repo" -w /repo ghcr.io/gitleaks/gitleaks:v8.28.0

# Fase 6
HORA ?= 05:00
FORCAR ?=
SAFRAS ?= 3
SEMENTE ?=
CONFIRMAR ?=

# Fase 5
VEZES ?= 5
CASO ?=
TAXA_PCT ?=
TIPO ?= cpf
MARCADAS ?=
A ?=
B ?=

# Fase 4
ALERTA ?=
INCLUIR_INCERTOS ?=
FORCAR_TESTE ?=
CONTRATO ?=
MINUTOS_CARGA ?= 10
RPS ?= 20

# Fase 3
DURACAO_MIN_E2E ?= 120
JOBS ?=
SEM_SAVEPOINT ?=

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
	streaming-up streaming-status streaming-down flink-build contratos-gerar \
	reconciliar-serving latencia-e2e metricas-janela metricas-postgres injetar-falhas conferir-dlq reprocessar-dlq alertas-conferir arquivo-conferir memoria \
	vm-validacao-up vm-validacao-down \
	consumo-up consumo-down consumo-build funcao-publicar api-contrato api-carga \
	alertas-entrega alertas-reenviar pagamento-marcado over90-referencia \
	observabilidade-up observabilidade-down recarregar-jobs pagamento-isolado rajada-marcada serving-retrato serving-comparar \
	replay replay-ponto replay-pontos chaos chaos-reiniciar-postgres \
	analitico-segredos analitico-publicar analitico-conferir-bundle treino-pd carga-diaria \
	carga-status firewall-fechar-sobra carga-agendar carga-desagendar safra-conferir \
	roll-rate-conferir pd-conferir analitico-retrato analitico-comparar \
	segredos spike-infra-up spike-acesso-amplo-on spike-acesso-amplo-off spike-excecao-privilegio \
	spike-limpar-credenciais spike-infra-down-banco spike-infra-down spike-infra-check \
	secrets-spike seed-spike spike-p3 spike-sonda spike-v1 spike-v2 spike-v3 spike-v4 \
	spike-higienizar spike-adr

## ---------------------------------------------------------------- Fase 1: infraestrutura
bootstrap:
	$(PY) infra.operar bootstrap

infra-up:
	$(PY) infra.operar up $(if $(TROCAR),--trocar $(TROCAR),)

infra-down:
	$(PY) infra.operar down

env:
	$(PY) infra.operar env

## ---------------------------------------------------------------- Fase 1: banco
# Fase 3: aplica as duas sequências (oltp V### e serving S###) e ativa os papéis.
migrate:
	$(PY) db.migrar $(if $(ATE),--ate $(ATE),)
	$(PY) db.migrar --banco serving
	$(PY) db.papeis

migrate-status:
	$(PY) db.migrar --status
	$(PY) db.migrar --banco serving --status

## ---------------------------------------------------------------- Fase 1: simulador
seed:
	docker compose --profile simulador run --rm --build simulator seed $(if $(LIMPAR),--limpar,)

live:
	docker compose --profile simulador run --rm --build simulator live \
		$(if $(RITMO),--ritmo $(RITMO),) $(if $(MAX_MINUTOS),--max-minutos $(MAX_MINUTOS),)

## ---------------------------------------------------------------- Stack local
up:
	docker compose up -d --build

# Fase 2: remove o conector e o slot antes de derrubar a stack (política de sessão).
# Uma falha na remoção do slot só avisa (`make slot-remover` depois).
# Fase 3: cancela os jobs sem savepoint e remove o volume de checkpoints: a sessão seguinte
# começa sem estado.
down:
	-$(PY) flink.operar down --sem-savepoint --tolerante
	-$(PY) connect.operar down --tolerante
	docker compose --profile streaming --profile simulador --profile observabilidade --profile consumo down
	-docker volume rm -f creditpulse_flink-checkpoints
	-rm -rf flink/.replay
	-rm -f observability/.estado/replay.json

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

## ---------------------------------------------------------------- Validação numa VM temporária
# Stack completa numa VM de 16 GB na região do banco (ADR 012, decisão 9). Sempre apagar no fim.
vm-validacao-up:
	bash infra/validacao_vm.sh criar

vm-validacao-down:
	bash infra/validacao_vm.sh apagar

## ---------------------------------------------------------------- Fase 3: streaming
streaming-up:
	$(PY) flink.operar up $(if $(SEM_SAVEPOINT),--sem-savepoint,) $(if $(JOBS),--jobs $(JOBS),)

streaming-status:
	$(PY) flink.operar status

streaming-down:
	$(PY) flink.operar down $(if $(SEM_SAVEPOINT),--sem-savepoint,)

flink-build:
	docker compose --profile streaming build jobmanager

contratos-gerar:
	$(PY) flink.contratos gerar

reconciliar-serving:
	$(PY) flink.reconciliar $(if $(SAIDA),--saida $(SAIDA),)

# Pico de memória por contêiner e da soma, durante DURACAO_MIN_MEMORIA minutos.
DURACAO_MIN_MEMORIA ?= 120
memoria:
	$(PY) flink.memoria --duracao-min $(DURACAO_MIN_MEMORIA) $(if $(SAIDA),--saida $(SAIDA),)

# Só a parte 4: linhas por tabela no ADLS da sessão × mensagens validadas.
arquivo-conferir:
	$(PY) flink.reconciliar --so-arquivo $(if $(SESSAO),--sessao $(SESSAO),) \
		$(if $(SAIDA),--saida $(SAIDA),)

# TAXA_PCT=2 [DURACAO_MIN=6]: em volume, para provocar o alerta de DLQ com o simulador ligado.
injetar-falhas:
	$(PY) flink.falhas injetar $(if $(CASOS),--casos $(CASOS),) $(if $(TAXA_PCT),--taxa-pct \
		$(TAXA_PCT) --duracao-min $(if $(filter file,$(origin DURACAO_MIN)),6,$(DURACAO_MIN)),)

conferir-dlq:
	$(PY) flink.falhas conferir $(if $(SAIDA),--saida $(SAIDA),)

reprocessar-dlq:
	$(PY) flink.falhas reprocessar $(if $(REGRA),--regra $(REGRA),) \
		$(if $(OFFSETS),--offsets $(OFFSETS),) $(if $(CORRECAO),--correcao $(CORRECAO),) \
		$(if $(CONFIRMAR),--confirmar,)

alertas-conferir:
	$(PY) flink.alertas $(if $(MARCADAS),--marcadas $(MARCADAS),) $(if $(SAIDA),--saida $(SAIDA),)

latencia-e2e:
	$(PY) flink.latencia --duracao-min $(DURACAO_MIN_E2E) $(if $(SAIDA),--saida $(SAIDA),)

# Gargalo da latência (ADR 012, decisão 17): Flink, sink do serving e Postgres durante a janela.
metricas-janela:
	$(PY) flink.metricas --duracao-min $(DURACAO_MIN_E2E) $(if $(SAIDA),--saida $(SAIDA),)

# CPU e créditos do Postgres no Azure Monitor; na máquina do operador, antes do infra-down.
# JANELA=docs/evidencias/fase-3/latencia-e2e.json ou INICIO=... FIM=... (ISO 8601).
metricas-postgres:
	$(PY) infra.metricas_postgres $(if $(JANELA),--janela $(JANELA),) \
		$(if $(INICIO),--inicio $(INICIO),) $(if $(FIM),--fim $(FIM),) $(if $(SAIDA),--saida $(SAIDA),)

## ---------------------------------------------------------------- Fase 4: consumo
consumo-up:
	docker compose --profile consumo up -d api alert-relay

consumo-down:
	docker compose --profile consumo stop api alert-relay

consumo-build:
	docker compose --profile consumo build api

# Empacota e publica a função de envio dos alertas e cria a assinatura do Event Grid.
funcao-publicar:
	$(PY) infra.operar funcao

api-contrato:
	$(PY) api.contrato --gerar

api-carga:
	$(PY) api.carga --minutos $(MINUTOS_CARGA) --rps $(RPS) $(if $(SAIDA),--saida $(SAIDA),)

alertas-entrega:
	$(PY) alert_relay.entrega $(if $(SAIDA),--saida $(SAIDA),)

alertas-reenviar:
	$(PY) alert_relay.reenviar $(if $(ALERTA),--alerta $(ALERTA),) \
		$(if $(INCLUIR_INCERTOS),--incluir-incertos,) $(if $(FORCAR_TESTE),--forcar-teste,)

pagamento-marcado:
	$(PY) simulator.pagamento_marcado --contrato $(CONTRATO)

over90-referencia:
	$(PY) db.consultas over90 $(if $(SAIDA),--saida $(SAIDA),)

## ---------------------------------------------------------------- Fase 5: operação
# Painel e alertas em http://127.0.0.1:3000. A pasta de estado precisa existir antes, senão o Docker
# a cria como root e os comandos que gravam nela falham.
observabilidade-up:
	mkdir -p observability/.estado
	docker compose --profile observabilidade up -d --build prometheus monitor-saude grafana

observabilidade-down:
	docker compose --profile observabilidade stop grafana monitor-saude

# Para e sobe os sete jobs VEZES vezes no mesmo TaskManager e mede Metaspace e classes.
recarregar-jobs:
	$(PY) flink.recarga --vezes $(VEZES) $(if $(SAIDA),--saida $(SAIDA),)

# Provoca na hora uma rajada de propostas; guarde a SAIDA para o `alertas-conferir MARCADAS=...`.
# Um pagamento depois de 20 min sem tráfego: demora até as tabelas de três jobs do serving.
pagamento-isolado:
	$(PY) flink.pagamento_isolado $(if $(CONTRATO),--contrato $(CONTRATO),) \
		$(if $(SAIDA),--saida $(SAIDA),)

rajada-marcada:
	$(PY) simulator.rajada_marcada --tipo $(TIPO) $(if $(SAIDA),--saida $(SAIDA),)

# O retrato traz os dados do serving: arquivo de trabalho, nunca evidência.
serving-retrato:
	$(PY) flink.comparar retrato --saida $(SAIDA)

serving-comparar:
	$(PY) flink.comparar comparar --a $(A) --b $(B) $(if $(SAIDA),--saida $(SAIDA),)

# Refaz o serving relendo os tópicos da sessão. Sem CONFIRMAR=1, só mostra o que faria.
# DATA pede o fuso: DATA=2026-12-28T10:30:00-03:00
replay:
	$(PY) flink.replay executar $(if $(OFFSET),--offset $(OFFSET),) $(if $(DATA),--data $(DATA),) \
		$(if $(CONFIRMAR),--confirmar,)

replay-ponto:
	$(PY) flink.replay ponto

replay-pontos:
	$(PY) flink.replay listar

# Provoca uma falha e prova que nada se perdeu nem se repetiu. 1: captura parada por 5 min;
# 2: TaskManager morto com uma janela aberta; 3: reinício do Postgres, provocado pelo alvo abaixo na
# máquina do operador, quando o comando pedir. O relatório vai para docs/evidencias/fase-5/.
chaos:
	$(PY) tests.caos --caso $(CASO)

chaos-reiniciar-postgres:
	$(PY) infra.reiniciar_postgres

## ---------------------------------------------------------------- Fase 6: analítico
# Secret scope `creditpulse` no Databricks (Key Vault e .env → workspace). Depois do `make env`.
analitico-segredos:
	$(PY) analitico.segredos

# Monta o wheel do pacote `analitico` e publica os dois jobs (DATABRICKS_HOST e DATABRICKS_TOKEN
# do .env). O CI só valida o bundle: o deploy é por este alvo.
analitico-publicar:
	$(PY) analitico.bundle --empacotar
	cd databricks && databricks bundle deploy -t validacao

analitico-conferir-bundle:
	$(PY) analitico.bundle --conferir

# Sem CONFIRMAR=1, o job só mostra as datas de treino e teste e a quantidade de retratos.
treino-pd:
	$(PY) analitico.orquestrar treino $(if $(CONFIRMAR),--confirmar,)

# Abre a regra do firewall, dispara a carga, espera (prazo de 60 min) e fecha a regra.
# FORCAR=AAAA-MM-DD recalcula esse dia sem ler partição nova (repetir o dia não muda linha).
carga-diaria:
	$(PY) analitico.orquestrar carga $(if $(FORCAR),--forcar-data-referencia $(FORCAR),)

carga-status:
	$(PY) analitico.orquestrar status

firewall-fechar-sobra:
	$(PY) analitico.orquestrar fechar-sobra

# Na VM: a carga no `cron`, todo dia às HORA de Brasília.
carga-agendar:
	$(PY) analitico.orquestrar agendar --hora $(HORA)

carga-desagendar:
	$(PY) analitico.orquestrar agendar --remover

safra-conferir:
	$(PY) analitico.conferir safra --safras $(SAFRAS) $(if $(SEMENTE),--semente $(SEMENTE),) \
		$(if $(SAIDA),--saida $(SAIDA),)

roll-rate-conferir:
	$(PY) analitico.conferir roll-rate $(if $(SAIDA),--saida $(SAIDA),)

pd-conferir:
	$(PY) analitico.conferir pd $(if $(SAIDA),--saida $(SAIDA),)

# O retrato traz os dados das tabelas diárias: arquivo de trabalho, nunca evidência.
analitico-retrato:
	$(PY) analitico.conferir retrato --saida $(SAIDA)

analitico-comparar:
	$(PY) analitico.conferir comparar --a $(A) --b $(B) $(if $(SAIDA),--saida $(SAIDA),)

## ---------------------------------------------------------------- Qualidade
lint:
	uv run ruff check .
	@for raiz in $(TF_RAIZES); do terraform -chdir=$$raiz fmt -check -recursive || exit 1; done

test: lint
	uv run pytest -m "not integracao"
	$(PY) infra.testar_integracao
	@for raiz in $(TF_RAIZES); do \
		terraform -chdir=$$raiz init -backend=false -input=false > /dev/null && \
		terraform -chdir=$$raiz test || exit 1; \
	done

# `.gitleaks-local.toml` (só na máquina do operador, fora do Git) = a configuração do CI mais o
# `.env` e o `infra/.vm/`, segredos locais que o .gitignore mantém fora do repositório (fase 3,
# segurança). Sem ele, vale a configuração do CI.
GITLEAKS_CONFIG := $(if $(wildcard .gitleaks-local.toml),.gitleaks-local.toml,.gitleaks.toml)
segredos:
	$(GITLEAKS) dir /repo --config /repo/$(GITLEAKS_CONFIG) --redact --no-banner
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
