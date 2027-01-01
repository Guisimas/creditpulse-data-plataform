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
