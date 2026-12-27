# PD do dia: tabela vazia na nuvem

`serving.pd_contrato` nasce vazia nesta fase; um modelo de uma fase posterior a preenche
(ADR 013, decisão 8). Conferido no Postgres do Azure em 26/12/2026 (02:20 UTC) e de novo em
27/12/2026.

## Estrutura e contagem

Arquivo: [`pd-estrutura.txt`](pd-estrutura.txt).

| Coluna | Tipo | Aceita nulo |
|---|---|---|
| `contrato_id` | bigint | não |
| `data_referencia` | date | não |
| `pd` | numeric | não |
| `faixa_risco` | character varying | não |
| `versao_modelo` | character varying | não |
| `escorado_em` | timestamp with time zone | não |

- Linhas: **0**.
- Chave primária `pk_pd_contrato`: `(contrato_id, data_referencia)`.
- Restrições: `pd` entre 0 e 1; `faixa_risco` em `baixo`, `medio` ou `alto`; `versao_modelo` não
  vazia.

## Acesso

| Papel | Pode |
|---|---|
| `api_reader` | só `SELECT` |
| `powerbi_reader` | só `SELECT` |
| `databricks_writer` | `SELECT`, `INSERT` e `UPDATE` (papel ainda sem login) |

## Testes

- `db/tests/test_serving_consumo.py`: a tabela nasce vazia, recusa valor inválido, a chave é por
  contrato e dia, e os papéis de leitura não gravam nela.
- `api/tests/test_respostas.py::test_pd_do_dia`: sem nota, a API devolve `pd: null`; com duas notas
  de datas diferentes, devolve a da maior `data_referencia`, com `versao_modelo` e `escorado_em`.

Os dois módulos fazem parte da suíte completa na VM (seção Testes do [`README.md`](README.md)).
