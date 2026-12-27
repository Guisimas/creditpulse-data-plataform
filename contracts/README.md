# Contratos dos eventos

Todo evento que trafega no Redpanda é serializado em Avro e tem o seu schema aqui, versionado.
O contrato da API e os eventos de alerta do Event Grid estão nas seções do fim.
O CI recusa qualquer mudança incompatível antes do
merge.

## Convenções

- **Um arquivo por subject do registro**, com o nome igual ao subject (`TopicNameStrategy`):
  `<tópico>-key.avsc` e `<tópico>-value.avsc`.
- **Pastas**:
  - `cdc/`: tópicos de captura (`cdc.core.*`) e operacionais (`cdc.monitoramento.sonda_latencia`,
    `__debezium-heartbeat.cdc`);
  - `dominio/`: eventos de negócio (`credito.*`).
- **Regra de compatibilidade pelo prefixo do tópico**:

  | Prefixo | Regra |
  |---|---|
  | `cdc.`, `__debezium-heartbeat.` | `BACKWARD` |
  | `credito.` | `BACKWARD_TRANSITIVE` (contra todas as versões anteriores) |

- **Formato**: JSON canônico (chaves ordenadas, indentação de 2 espaços, `\n` no fim).
- **DLQs** (`dlq.cdc`, `dlq.dominio`) não têm schema: bytes mais cabeçalhos.

## De onde vêm

- **Captura (`cdc/`)**: gerados pelo Debezium e registrados por ele no registro de schemas.
  Eles são **exportados** do registro para cá; não se escreve à mão.
- **Domínio (`dominio/`)**: escritos à mão a partir do modelo de eventos de domínio e registrados pelo
  `make cdc-up` (`python -m contracts registrar`). O produtor (Flink) chega na fase 3.
  As faixas de atraso usam os símbolos `em_dia, atraso_1_30, atraso_31_60, atraso_61_90, mais_90`,
  porque o Avro não aceita símbolo que comece com dígito (ADR 011).

## Comandos

| Alvo | O que faz |
|---|---|
| `make contratos-checar` | Mesma checagem do CI, contra `origin/main`. Precisa de um registro de schemas em `CONTRATOS_REGISTRO` (padrão: o da stack local, em `http://localhost:18081`); cria e apaga subjects temporários `checagem-*`. |
| `make contratos-registrar` | Define a regra de compatibilidade de todos os subjects e registra os de domínio. |
| `make contratos-exportar` | Grava em `cdc/` a última versão de cada subject de captura do registro. |
| `make contratos-conferir` | Compara `cdc/` com o registro e aponta divergências. |

Fluxo para atualizar os contratos de captura depois de uma migração:

1. `make up`, `make cdc-up ESPERAR=1` e `make migrate` (com a captura ligada).
2. Gerar pelo menos um evento em cada tópico afetado (o simulador ao vivo faz isso).
3. `make contratos-exportar` e revisar o diff.
4. `make contratos-conferir` sem divergência e commitar a migração e os `.avsc` no mesmo PR.

O registro de schemas não persiste entre sessões da stack (`make down` apaga tudo): os passos 1 a
3 precisam acontecer na mesma sessão.

## O que o CI checa (`python -m contracts checar`)

1. Todo `.avsc` é JSON válido, é um schema Avro válido e tem um nome de subject conhecido.
2. Para cada arquivo **alterado** em relação à branch base:
   - **política do projeto**: remover um campo obrigatório (sem `default`) ou mudar o tipo dele é
     vermelho, mesmo que o Avro aceite. No `BACKWARD`, remover campo é compatível para o leitor
     novo, mas quebra os consumidores que ainda usam o campo; a política do projeto exige tópico `.v2`;
   - **regra do registro**: todas as versões que o arquivo teve na história da base são
     registradas num registro descartável, e o arquivo novo é testado com a regra do subject.
3. Um arquivo **removido ou renomeado** deixa o build vermelho.
4. A mensagem aponta o subject, o campo (removido, novo sem `default`, tipo alterado) e a regra.

## Contrato da API (`api/openapi.json`)

O OpenAPI da API de risco (`/v1`) fica versionado em `api/openapi.json`, gerado pela própria
aplicação (`make api-contrato`, que roda `python -m api.contrato --gerar`). O CI roda
`python -m api.contrato --conferir` e falha se o OpenAPI gerado diferir do versionado: mudar um
modelo ou uma rota exige regenerar o arquivo e revisar o diff no mesmo PR. Campo removido ou com
tipo trocado numa resposta é mudança incompatível: vai para um prefixo novo (`/v2`), com o `/v1`
mantido até os consumidores migrarem.

O campo `pd` das respostas já faz parte do contrato, nulo enquanto `serving.pd_contrato` estiver
vazia. Quando o modelo de PD passar a gravar notas, as respostas trazem a nota mais recente de
cada contrato com o mesmo formato: nada muda no OpenAPI nem nos consumidores.

## Eventos do Event Grid (alertas)

O `alert-relay` publica no tópico do Event Grid em CloudEvents 1.0 (`source`
`/creditpulse/alert-relay`, `datacontenttype` `application/json`), e a Function `enviar_alerta`
os recebe um a um. O evento só identifica o que enviar. A Function lê o conteúdo do `serving`,
que é a fonte única. Os dois lados ficam em `alert_relay/publicador.py` e
`functions/alertas/envio.py`, e os testes de cada lado conferem o formato.

| `type` | Quando | `id` | `data` |
|---|---|---|---|
| `br.creditpulse.alerta.v1` | cada `VELOCITY_CHECK` e `CONCENTRACAO` | o `alerta_id` | `alerta_id`, `tipo`, `reenvio` |
| `br.creditpulse.alerta.resumo.v1` | os `FAIXA_ATRASO` de um dia simulado (até 500 por evento) | UUID v5 da data e dos `alerta_id`s ordenados | `data_referencia`, `alerta_ids`, `reenvio` |

- O `id` é estável: a releitura do relay gera o mesmo evento. Quem impede mensagem duplicada é a
  Function, que reserva o alerta antes de enviar. O `id` não basta para isso.
- `reenvio: true` só sai do `make alertas-reenviar`; só com ele a Function aceita um alerta
  `falhou`. `incluir_incertos: true` (junto com `reenvio`) libera também os `envio_incerto`.
- Campo novo em `data` é mudança compatível, porque a Function ignora o que não conhece. Mudar o
  significado de um campo ou remover um exige um `type` novo (`.v2`), com a Function aceitando
  os dois durante a troca.

## Política de evolução

- **Mudança compatível** (campo novo com `default`, campo opcional): vira nova versão no mesmo
  tópico. É o caso de uma coluna nova que aceita nulo numa tabela capturada.
- **Mudança incompatível** (remover ou renomear campo obrigatório, mudar tipo): cria um tópico
  `.v2`, com escrita nos dois tópicos durante a migração dos consumidores e um ADR registrando a
  decisão. O contrato antigo só sai depois que nenhum consumidor o usa.
- **Mudança incompatível vinda do banco**:
  - **mudança de tipo** de uma coluna capturada: o registro de schemas recusa a nova versão e o
    conector falha de forma visível (`make cdc-status`, motivo higienizado);
  - **remoção de coluna** (`DROP COLUMN`): no `BACKWARD`, a versão sem o campo é **aceita** pelo
    registro em tempo de execução, e a captura segue. Só a política do CI barra essa mudança, no
    PR que atualiza o contrato exportado. Por isso toda migração que mexe numa tabela capturada
    vai no mesmo PR que os `.avsc` exportados (fluxo acima).

  Nos dois casos, a correção segue a mesma política: tópico `.v2`, escrita dupla e ADR, e só
  depois a migração no banco.
