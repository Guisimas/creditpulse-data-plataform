# Power BI: over90 e atualização ao vivo

Validação de 27/12/2026 com o responsável, no Power BI Desktop
([`CreditPulse.pbix`](../../../powerbi/CreditPulse.pbix)): DirectQuery sobre o `serving`, com o papel
`powerbi_reader` e atualização de página a cada 5 s nas duas páginas. Os jobs do Flink rodavam na VM
de validação.

| Critério | Meta | Medido | Resultado |
|---|---|---|---|
| Um pagamento aparece no relatório, sem ação na tela | até 30 s | cerca de 7 s | **aprovado** |
| Over90 igual à consulta de referência | diferença zero | zero nas 3 modalidades e no total | **aprovado** |

## Pagamento ao vivo

Com o simulador ligado e a página "Carteira ao vivo" filtrada em pessoal/RR, foi rodado
`make pagamento-marcado CONTRATO=6394`. Saída completa em
[`powerbi-pagamento.json`](powerbi-pagamento.json). A tela foi gravada com um relógio visível; a
gravação fica com o responsável, fora do repositório.

| Momento ou valor | |
|---|---|
| Commit do pagamento no `oltp` | 17:38:37,992 |
| Saldo novo na tela | relógio da gravação em 17:38:44 |
| Saldo do segmento antes | R$ 172.022,33 |
| Saldo esperado (amortização de R$ 401,19) | R$ 171.621,14 |
| Saldo exibido | R$ 171.621,14 |

- Foi medido **um** pagamento; não é um percentil. O relógio da gravação tem resolução de 1 s, e pela
  duração dos quadros a diferença foi de 7,3 s.
- O relógio do computador estava 58,3 s adiantado em relação ao Postgres. O `commit_em` e o relógio da
  gravação são do mesmo computador, então a diferença entre eles não muda. É por isso que o
  "Atualizado em", que vem do servidor, aparece quase 1 min atrás do relógio.

## Over90

Com o simulador parado, os sete jobs com atraso zero e o saldo por modalidade igual ao do `oltp`
(dia simulado 19/03/2026). Referência: [`over90-referencia.json`](over90-referencia.json)
(`make over90-referencia`); relatório: [`carteira-ao-vivo.png`](../../../powerbi/prints/carteira-ao-vivo.png).
Os valores do relatório e da consulta são iguais até os centavos:

| Modalidade | Saldo total | Saldo acima de 90 dias | Over90 | Diferença |
|---|---:|---:|---:|---:|
| cartao | 13.082.338,25 | 577.343,11 | 4,41% | 0 |
| consignado | 99.589.228,26 | 604.426,46 | 0,61% | 0 |
| pessoal | 93.341.659,83 | 1.911.270,22 | 2,05% | 0 |
| **Total** | **206.013.226,34** | **3.093.039,79** | **1,50%** | **0** |

## Página "Atraso e alertas"

[`atraso-e-alertas.png`](../../../powerbi/prints/atraso-e-alertas.png), no mesmo momento. Conferido com
o banco: 109 transições no dia, 5 entradas acima de 90 dias e 435 alertas, todos enviados. Nenhum CPF.

## O que deu errado

- **Visuais de transição vazios na primeira tentativa.** O `serving` não tinha transições de 07 a
  09/03/2026, incluindo o dia corrente. Esses dias foram fechados em 26/12, com a gravação travada
  ([`posicao-simulador-parado.md`](posicao-simulador-parado.md)), e a sessão nova recria os saldos, mas
  não as transições passadas. Com o simulador ligado, os dias novos foram preenchidos. A lacuna
  continua: 07 e 08/03 sem transições e 09/03 só com as que chegaram depois (49).
- **"Alertas com falha" em branco.** O Power BI mostra uma contagem vazia como branco. A medida passou a
  somar zero e exibe 0.
- **TaskManager encerrado na terceira carga dos jobs no mesmo processo**, com
  `OutOfMemoryError: Metaspace` ([`pbi-metaspace.log`](logs-powerbi/pbi-metaspace.log)). Um TaskManager
  novo e `make streaming-up` retomaram os sete jobs dos savepoints. Não foi investigado se há vazamento
  de classes; até lá, recriar o TaskManager ao reiniciar os jobs várias vezes.
