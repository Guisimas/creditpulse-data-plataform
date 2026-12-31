# Evidências da fase 5: operação de produção

Validada no Azure em 28 e 29/12/2026. Todos os critérios da fase aprovados. Decisões em
[`docs/adr/014-operacao.md`](../../adr/014-operacao.md).

## Critérios

| Critério | Resultado | Evidência |
|---|---|---|
| Job `posicao`: depois de pelo menos 20 min sem tráfego e com o simulador parado, um pagamento isolado chega ao `serving` sem esperar o TCP desistir. Causa reproduzida e confirmada antes da correção, e latência medida de novo depois dela. Vale também para `carteira` e `espelho` | aprovado: 21,5 s na `posicao`, 21,0 s no `carteira` e 37,1 s no `espelho` (limite: 60 s) | [`pagamento-isolado.md`](pagamento-isolado.md) |
| Flink: recarregar os sete jobs pelo menos cinco vezes no mesmo TaskManager não o derruba por falta de Metaspace. Vazamento de classes investigado antes de aumentar o limite | aprovado: cinco recargas no mesmo processo, uso de memória 0,15% maior | [`metaspace.md`](metaspace.md) |
| Discord: o CPF mascarado aparece com todos os asteriscos, sem virar negrito, com teste da mensagem | aprovado: no canal, `***.647.570-**`, sem negrito (alerta de 28/12, CPF sintético) | [`discord-mascara.png`](discord-mascara.png), `functions/tests/test_mensagem.py` |
| O painel "Saúde do pipeline" mostra todos os indicadores previstos | aprovado | [`painel.md`](painel.md) |
| Os quatro alertas operacionais estão configurados, e três disparam quando provocados de propósito: lag, conector do Debezium parado e DLQ. O de carga diária atrasada é testado na fase 6 | aprovado: os três dispararam e normalizaram | [`alertas.md`](alertas.md) |
| Teste de caos 1: Debezium parado por 5 minutos → sem perda nem duplicidade | aprovado: volta em 4 min 02 s | [`caos.md`](caos.md) |
| Teste de caos 2: TaskManager do Flink derrubado no meio de uma janela → o job retoma do checkpoint e o `serving` fica igual ao de uma execução sem falha | aprovado: volta em 41 s, `serving` idêntico | [`caos.md`](caos.md) |
| Teste de caos 3: Postgres do Azure reiniciado → o pipeline se recupera sozinho, sem intervenção manual | aprovado: volta em 5 min 13 s | [`caos.md`](caos.md) |
| Replay: reprocessar a partir de um offset ou data reconstrói o `serving` com o mesmo resultado | aprovado: zero diferença por offset, por data e repetido | [`replay.md`](replay.md) |
| O runbook cobre quatro cenários: lag alto, schema incompatível, DLQ crescendo e carga diária atrasada. O procedimento da carga diária é escrito nesta fase e testado na fase 6 | aprovado: três exercitados; o da carga diária está escrito e é testado na fase 6 | [`runbook.md`](runbook.md) |
| O CI roda lint, testes unitários, testes de integração com Testcontainers, checagem de contratos e `terraform plan` | aprovado | [`ci.md`](ci.md) |

## Validação completa (28 e 29/12/2026)

| Medida | Resultado |
|---|---|
| Latência ponta a ponta em 2 h ao vivo, p95 | 8,4 s (14,4 s na fase 3, na mesma VM) |
| Reconciliação de captura, `serving` e arquivo | zero diferença |
| CPU média do Postgres B1ms nas 2 h | 19,5% ([`metricas-postgres.json`](metricas-postgres.json)) |
| Memória usada pelos contêineres, pico | 5.221 MiB |
| Testes na VM | 668 sem contêiner, 442 de integração e 157 do Maven ([logs](logs-testes/)) |
| Custo de 28 e 29/12 | R$ 30,12 apurado (R$ 21,05 em 28/12 e R$ 9,07 em 29/12, quase todo da VM de validação; [`custo-final.json`](custo-final.json)). A consulta logo após a remoção dava R$ 7,91, ainda parcial ([`custo.json`](custo.json)) |

O ambiente e a VM foram removidos em 29/12. O passo a passo com horários está em [`progresso.log`](progresso.log).

Na primeira rodada de integração, 4 dos 442 testes falharam, por causa da suíte e não do produto. Três
precisam do banco recém-carregado e rodavam depois de testes que simulam dias novos; o quarto media a memória das
cargas em momentos diferentes. `make test` passou a usar a mesma divisão do CI, a medição ficou uniforme e as
três partes atingidas foram repetidas, sem falhas.

Defeitos encontrados na validação e corrigidos:

| Defeito | Efeito | Onde |
|---|---|---|
| A trava anti-CPF recusava 1 em cada ~130 aparelhos | o job `espelho` parava de gravar alertas | [`caos.md`](caos.md) |
| Bloco de memória do RocksDB maior que a cota do job | a `concentracao` travava depois da carga | [`rocksdb.md`](rocksdb.md) |
| O lag contava mensagens já processadas | o alerta "Lag alto" disparava à toa | [`alertas.md`](alertas.md) |
| O plano do CI via a Function sempre alterada, e o segundo `infra-up` falhava | ruído no CI e erro ao repetir o comando | [`ci.md`](ci.md) |

**Exceção mantida:** a soma dos limites de memória dos contêineres (8.960 MiB) passa do teto de 8.192, como na
fase 4. O uso real fica abaixo dele ([`painel.md`](painel.md)).

## Sessão de diagnóstico (28/12/2026)

Uma sessão curta no Azure, com o código da fase 4, só para confirmar as causas. O ambiente foi removido
no fim. Tentativas que falharam ao criar o ambiente:

1. A conexão caiu quando o Terraform pegava a trava do estado, e nada foi criado. A trava ficou presa
   e foi solta à mão, depois de conferir que nenhum Terraform rodava.
2. Os recursos foram criados, mas a saída `storage_por_identidade` do módulo da função falhou com
   `Invalid index`: a configuração do aplicativo ainda não tinha a chave. Repetir o comando resolveu.

O custo do dia ainda não estava apurado: `custo-diagnostico-parcial.json`. As métricas do Postgres
estão em `metricas-postgres-diagnostico.json`.
