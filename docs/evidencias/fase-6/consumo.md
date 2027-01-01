# API e leitura do Power BI

| Verificação | Resultado |
|---|---|
| 100 min de carga na API durante a sessão ao vivo | 12.000 respostas, todas 200; p95 de 22,4 ms (meta: 100 ms) |
| Risco do cliente, um caso de cada faixa | PD, faixa, versão e data iguais aos de `serving.pd_contrato` |
| Contrato sem nota no dia | 200, com `pd: null` |
| Sem chave ou com chave errada | 401 |
| Cliente inexistente | 404 |
| Carteira e alertas | 200 |
| Leitura com o papel `powerbi_reader`, da máquina do operador | as três tabelas diárias e as da carteira |

Arquivos: [`api-carga.json`](api-carga.json) e [`consumo.json`](consumo.json).

O envio de alertas ao canal não foi exercitado nesta sessão: o código da Function não foi publicado, e os alertas
ficaram como `pendente` no painel. Ele foi validado na fase 4.

## Páginas do Power BI

Montadas em 01/01/2027, depois da carga agendada. Valores conferidos com o `serving`:

- [**Safras**](../../../powerbi/prints/safras.png): a 2025-04 é a pior curva em over30, over60 e over90.
- [**Roll rate**](../../../powerbi/prints/roll-rate.png): no mês 2026-04, cada linha soma 100%.
- [**Risco**](../../../powerbi/prints/risco.png): referência 15/05/2026 e PD médio de 0,0690; por modalidade, 0,1271 no
  cartão, 0,0739 no pessoal e 0,0128 no consignado, iguais à consulta direta.

Num ambiente novo o servidor do Postgres muda de nome, e as tabelas em DirectQuery continuam no antigo. Na primeira
montagem, modalidade e UF ficaram vazias por isso. A correção é trocar a fonte em **Transformar dados →
Configurações da fonte de dados**.
