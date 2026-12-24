# flink/

Jobs Flink da fase 3 (processamento em streaming). Um projeto Maven gera
`creditpulse-flink.jar`, montado dentro da imagem `creditpulse/flink` (`make flink-build`); a
máquina do desenvolvedor não precisa de JDK nem de Maven.

| Pasta / arquivo | Conteúdo |
|---|---|
| `src/main/java/br/creditpulse/flink/validador/` | job `validador`: decodificação, DQ-01 a DQ-06, dia simulado |
| `src/main/java/br/creditpulse/flink/posicao/` | job `posicao`: posição por contrato, faixa, transição, provisão |
| `src/main/java/br/creditpulse/flink/comum/` | ids, máscara de CPF, faixas, regras, produtos, serdes e sinks |
| `src/main/java/br/creditpulse/flink/sql/ExecutorSql.java` | roda `sql/<job>.sql` como job SQL |
| `sql/` | `carteira`, `velocity`, `concentracao`, `espelho`, `arquivamento` e `teste_dominio` |
| `config/regras.toml` | parâmetros das regras |
| `falhas/catalogo.toml` | catálogo do injetor de falhas |
| `*.py` | CLIs de operação: `operar`, `falhas`, `reconciliar`, `latencia`, `alertas`, `memoria`, `contratos` |

## Testes

```bash
cd flink && mvn -B verify      # cenários com harness e MiniCluster, sem nuvem
uv run pytest flink/tests      # CLIs; os de integração são marcados `lento`
```

## Ids determinísticos (UUID v5)

Os ids dos eventos de domínio são UUID v5 (SHA-1) sobre um namespace fixo do projeto:

```text
namespace = a6b58a31-3e04-5193-8bea-05dc99f151dc     # uuid5(NAMESPACE_DNS, "creditpulse.flink")
```

| Id | Texto de entrada | Exemplo |
|---|---|---|
| `evento_id` (transição de faixa) | `<contrato_id>\|<data_referencia AAAA-MM-DD>\|<faixa_nova, rótulo da faixa>` | `123\|2026-03-15\|31_60` → `c253c35c-28a2-5f41-bb49-b7a51280acae` |
| `alerta_id` | `<tipo>\|<entidade>\|<janela>` | `FAIXA_ATRASO\|contrato:123\|2026-03-15` → `78c4b0da-a773-5277-b93e-a8193882c00d` |

A entidade do `alerta_id` é `contrato:<contrato_id>`, `cpf:<cliente_id>` (nunca o CPF),
`dispositivo:<dispositivo_id>` ou `segmento:<UF>/<modalidade>`. A janela é a `data_referencia`
(`AAAA-MM-DD`) no FAIXA_ATRASO e o início do episódio em UTC (`AAAA-MM-DDTHH:MM:SS`) nas regras de
janela: `VELOCITY_CHECK|cpf:42|2026-03-15T10:00:00` → `0b3c2243-c656-515d-b968-cf78449d80e4`.

Os rótulos de faixa são `em_dia`, `1_30`, `31_60`, `61_90` e `mais_90`; os símbolos Avro
equivalentes do contrato `credito.contrato.faixa_atraso.v1` são `em_dia`, `atraso_1_30`,
`atraso_31_60`, `atraso_61_90` e `mais_90` (ADR 011).

Os mesmos vetores são conferidos pelos testes Java (`IdsTest`) e Python (`flink/tests/test_alertas.py`).
