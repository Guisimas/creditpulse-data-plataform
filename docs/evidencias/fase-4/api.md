# API: tempo de resposta, disponibilidade e chave de acesso

Medição de 26/12/2026, das 01:35:56 às 01:45:56 UTC, na VM de validação (Standard_D4s_v4), com a API
em contêiner, o simulador ao vivo e os sete jobs do Flink gravando no `serving` (Postgres B1ms).

## Carga (`make api-carga`)

Arquivo: [`api-carga.json`](api-carga.json) (`ok: true`). 20 requisições/s por 10 min, com ids
sorteados do `serving` (1.000 clientes e 1.000 contratos).

| Rota | Chamadas | p50 | p95 (cliente) | p99 | Máximo | p95 (`/metrics`) |
|---|---:|---:|---:|---:|---:|---:|
| `/v1/clientes/{cliente_id}/risco` | 4.867 | 20,4 ms | 35,2 ms | 51,3 ms | 95,0 ms | 39,1 ms |
| `/v1/contratos/{contrato_id}` | 2.957 | 11,9 ms | 19,9 ms | 29,1 ms | 99,5 ms | 22,2 ms |
| `/v1/carteira` | 1.773 | 9,6 ms | 16,5 ms | 21,3 ms | 26,9 ms | 17,5 ms |
| `/v1/alertas` | 1.799 | 10,1 ms | 17,2 ms | 23,7 ms | 32,1 ms | 18,9 ms |
| `/health` | 604 | 6,5 ms | 12,4 ms | 17,1 ms | 20,7 ms | 8,8 ms |
| **total** | **12.000** | **14,5 ms** | **29,0 ms** | **40,6 ms** | **99,5 ms** | |

- Meta de p95 < 100 ms: **aprovada** nas duas fontes, em todas as rotas. O p95 do `/metrics` é
  estimado pelos intervalos do histograma do Prometheus e por isso difere um pouco do cliente.
- Meta de disponibilidade ≥ 99%: **aprovada**, 100% (12.000 respostas 200).

## Chave de acesso

Sem chave e com chave errada, os quatro endpoints de dados respondem **401** (8 de 8 casos, bloco
`sem_chave` do `api-carga.json`). Conferência à parte com `curl` em `/v1/carteira`, depois da janela:
[`api-401.txt`](api-401.txt). Que a resposta 401 não traz dado é conferido por
`api/tests/test_seguranca.py`.

## Contrato das respostas

`api/tests/test_contrato_openapi.py` compara o OpenAPI gerado com o versionado
(`contracts/api/openapi.json`), e `api/tests/test_respostas.py` valida as respostas contra ele, com
um Postgres real. O resultado está na seção Testes do [`README.md`](README.md). A saúde da API logo
depois da subida está em [`api-saude.json`](api-saude.json).

## Tentativa que falhou

A primeira execução da carga (01:27:25 UTC) parou antes de medir, com
`InvalidColumnReference: for SELECT DISTINCT, ORDER BY expressions must appear in select list`: a
consulta que sorteia os clientes juntava `DISTINCT` e `ORDER BY random()`. O `DISTINCT` passou para
uma subconsulta em `api/carga.py`, com o teste `test_carga_amostra_ids_do_serving` num Postgres
real, e a segunda execução é a desta página. Log: [`logs-sessao/api-carga.log`](logs-sessao/api-carga.log).
