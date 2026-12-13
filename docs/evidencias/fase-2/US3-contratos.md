# US3 — Contratos versionados que o CI protege (SC-005)

Dois PRs de teste no GitHub, abertos contra a branch `003-cdc-contratos` (onde os contratos já
existem) e fechados sem merge em 2026-12-13.

| PR | Mudança | Job `contratos` | Execução |
|---|---|---|---|
| [#2](https://github.com/Guisimas/creditpulse-data-plataform/pull/2) | remove o campo obrigatório `saldo_devedor` do registro `Value` de `contracts/cdc/cdc.core.contrato-value.avsc` | **vermelho** | [run 49066920802](https://github.com/Guisimas/creditpulse-data-plataform/actions/runs/49066920802) |
| [#3](https://github.com/Guisimas/creditpulse-data-plataform/pull/3) | adiciona `canal_notificacao` (`["null","string"]`, `default: null`) a `contracts/dominio/credito.alerta.v1-value.avsc` | **verde** | [run 49066932797](https://github.com/Guisimas/creditpulse-data-plataform/actions/runs/49066932797) |

Mensagem do CI no PR #2:

```text
VERMELHO cdc.core.contrato-value (BACKWARD): campo obrigatório `Value.saldo_devedor` removido;
mudança incompatível pela política do projeto: crie um tópico .v2 com escrita dupla e ADR
(contracts/README.md)
```

No PR #3, o job `python` falhou de propósito: `contracts/tests/test_dominio.py` fixa a lista de
campos da seção 5 do PRD, então um campo novo no contrato exige atualizar o teste no mesmo PR.

## Por que a política do projeto, além do registro

No `BACKWARD` do Avro, remover um campo é compatível (o leitor novo o ignora). A constituição
(princípio I) e o PRD (seção 5) tratam a remoção ou a mudança de tipo de um campo obrigatório como
incompatível, porque quebra os consumidores que ainda leem o campo. Por isso a checagem
(`python -m contracts checar`) recusa essas mudanças antes de consultar o registro descartável.
Campos novos sem `default` e incompatibilidades transitivas são recusados pelo registro.

## Conferência repositório × registro

Na sessão de validação, `make contratos-exportar` gravou os 16 contratos de captura e
`make contratos-conferir` confirmou os 16 iguais ao registro de schemas.

## CI do PR principal

[PR #1](https://github.com/Guisimas/creditpulse-data-plataform/pull/1), [run 49066881768](https://github.com/Guisimas/creditpulse-data-plataform/actions/runs/49066881768):
todos os jobs verdes (`python` com os testes de integração da captura, `contratos`,
`terraform` nas três raízes e `segredos`), em ~12 min.
