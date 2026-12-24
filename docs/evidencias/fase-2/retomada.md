# US2 — Captura que para e volta sem perder eventos

## Conector derrubado por 5 minutos (SC-004)

Duas rodadas separadas, cada uma com o simulador ao vivo por 10 min, o Connect fora por 5 min a
partir do primeiro minuto e a reconciliação de estado com o simulador parado.

| Rodada | Como parou | Resultado | Repetidos | Evidência |
|---|---|---|---|---|
| 1 | `docker compose stop connect` (limpa) | diferença 0 em contagem e somas, 6 tabelas | 0 | [`parada-limpa.json`](parada-limpa.json) |
| 2 | `docker compose kill -s SIGKILL connect` (brusca) | diferença 0 em contagem e somas, 6 tabelas | 231 | [`parada-brusca.json`](parada-brusca.json) |

Na rodada brusca, o conector reenviou os eventos desde a última posição salva (entrega pelo menos
uma vez); a reconciliação os contou e o estado reconstruído continuou igual ao banco.

## Slot durante as paradas (SC-007)

O `monitor-slot` registrou o slot inativo e crescendo durante as paradas, com máximo de
**~39 MiB** na rodada limpa e ~36 MiB na brusca, longe do aviso de 768 MiB. Nenhum
`slot_perto_do_limite` foi emitido na validação.

## Fim de sessão (US2, cenários 6 e 7)

`make down` (equivalente: `python -m connect.operar down --tolerante` e `docker compose down`):
eventos `conector_removido` e `slot_removido`; depois, `make slot` mostra `"existe": false`. A
subida seguinte refaz o retrato, como na sessão desta validação (que começou com um `down`
seguido de `up` e de um retrato completo).

O ciclo `down` → sobra de slot → `up` com retrato refeito também é coberto pelo teste de
integração `test_down_e_sobra_de_slot_refazem_o_retrato`.
