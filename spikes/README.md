# Fase 0 — validação de viabilidade

Esta pasta guarda as verificações que provam (ou derrubam) as premissas de rede e capacidade
antes de construir o CreditPulse. Este arquivo é a instrução de reprodução: a segunda execução
de cada verificação segue só o que está aqui.

| Verificação | O que prova | Alvo |
|---|---|---|
| P3 | A conta do Azure tem a oferta gratuita do Postgres B1MS | `make spike-p3` |
| Sonda | O Databricks Free Edition alcança o Postgres (5432) e o ADLS (443) | `make spike-sonda` |
| V1 | O Databricks grava no banco `serving` sem duplicar | `make spike-v1` |
| V2 | O Databricks lê o Parquet particionado no ADLS | `make spike-v2` |
| V3 | O Debezium local captura insert e update do Postgres no Azure em < 10 s | `make spike-v3` |
| V4 | A stack local cabe em 8 GiB por 30 min com a V3 rodando | `make spike-v4` |

Cada verificação grava um registro em `spikes/resultados/<id>.json`. O veredito só fica
`aprovado` depois de **duas execuções seguidas com sucesso e com o mesmo método**; trocar de
método ou falhar no meio reinicia a contagem.

## Pré-requisitos

- Docker Desktop (WSL2), Terraform ≥ 1.9, Azure CLI, Databricks CLI, GNU make e `uv`.
- `az login` na assinatura da fase e `databricks auth login` no workspace Free Edition.
- `.env` copiado de `.env.example` e preenchido (`IP_LOCAL`, `EMAIL_ALERTA`, `FIM_DA_FASE`).
- `make test` passando.

Se a rede usar inspeção de TLS (proxy corporativo), defina `UV_SYSTEM_CERTS=1` no ambiente para
o `uv` baixar os pacotes.

Nenhuma credencial é impressa nem versionada: senhas ficam no state local do Terraform (fora do
git), no secret scope `spike` do Databricks e no `.env`, e todos são apagados no encerramento.

## Ordem dos alvos

1. **Gratuidade (P3)**: no portal do Azure, confira se o Postgres B1MS está coberto pela oferta
   de 12 meses e salve a captura em `spikes/evidencias/bruto/`. Rode duas vezes:

   ```sh
   make spike-p3 COBERTO=sim CAPTURA=spikes/evidencias/bruto/P3-exec1-portal.png
   ```

   Se não estiver coberto (`COBERTO=nao`), o servidor será pago: rode a sonda, a V1, a V3 e a
   V4 em sequência e `make infra-down-banco` logo depois (no máximo 8 horas de servidor).

2. **Infraestrutura e dados**:

   ```sh
   make infra-up        # cria tudo só com a regra do IP local
   make seed-spike      # tabelas e usuários de teste + Parquet no ADLS
   make secrets-spike   # secret scope `spike` e SAS de delegação de usuário
   ```

   Se o `infra-up` falhar no meio, rode `make infra-down` antes de tentar de novo.

3. **Sonda e V1, dentro de janelas de no máximo 60 minutos**:

   ```sh
   make infra-acesso-amplo-on MOTIVO=sonda-banco
   make spike-sonda CONTA_VERIFICADA=nao   # ou sim, se a conta do Databricks estiver verificada
   make infra-acesso-amplo-off

   make infra-acesso-amplo-on MOTIVO=V1-escrita-serving
   make spike-v1
   make spike-v1
   make infra-acesso-amplo-off
   ```

   O `spike-v1` tenta JDBC e depois Python; na segunda execução, só o método que funcionou. Se a
   execução não rodar como job no Databricks, rode o notebook à mão e passe o JSON da saída:
   `make spike-v1 RESULTADO=caminho/do/resultado.json`.

4. **V2, com a janela fechada**:

   ```sh
   make spike-v2
   make spike-v2
   ```

5. **V3 e V4 juntas** (dois terminais):

   ```sh
   make up
   make spike-v4                 # terminal 1: 30 min de medição
   make spike-v3 && make spike-v3   # terminal 2: cada execução pausa o conector por 5 min
   ```

   Se o Debezium falhar só com o privilégio mínimo: `make excecao-privilegio` e rode a V3 mais
   duas vezes; o veredito fica `aprovado_com_excecao`.

6. **Evidências e ADR**:

   ```sh
   make higienizar   # gera spikes/evidencias/ sem dados sensíveis; falha se sobrar algum
   make adr          # rascunho de docs/adr/009-viabilidade-fase-0.md
   ```

   Tarje as capturas de tela à mão e salve a versão revisada em `spikes/evidencias/` com o mesmo
   nome. Complete no ADR as partes marcadas "a preencher".

7. **Encerramento**:

   ```sh
   make down
   make infra-down
   make infra-check   # 0 recursos, 0 regras amplas, nenhuma credencial restante
   ```

   Pelo menos 48 horas depois, leia o custo do resource group no Azure e registre no ADR e no
   `custo_usd` de cada recurso em `spikes/resultados/recursos.json`. Depois apague
   `spikes/evidencias/bruto/`.

## Estrutura

```text
spikes/
├── sql/            tabelas, usuários e publicação de teste
├── databricks/     notebooks (sonda, V1, V2) em formato fonte
├── connect/        configuração do conector Debezium
├── verificacoes/   P3, V1 a V4 e a exceção de privilégio
├── resultados/     registros de veredito, janelas, sonda e inventário de recursos
├── evidencias/     evidências higienizadas (bruto/ fica fora do git)
└── tests/          testes unitários (make test)
```
