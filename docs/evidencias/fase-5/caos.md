# Falhas provocadas

Na VM de validação, em 28/12/2026 (UTC), com o simulador gravando. Cada caso confere o estado inicial, provoca
a falha, espera a volta **sem ninguém tocar em nada** (limite: 10 minutos) e compara banco, tópicos, `serving` e
arquivo.

| Caso | Falha | Voltou ao normal em | Perda | Duplicidade | Relatório |
|---|---|---|---|---|---|
| 1 | captura parada por 5 min | **4 min 02 s** | 0 | 0 | [`caos-1.json`](caos-1.json) |
| 2 | TaskManager morto com `SIGKILL`, com uma janela de velocity aberta | **41 s** | 0 | 0 | [`caos-2.json`](caos-2.json) |
| 3 | reinício do Postgres, que guarda a origem e o `serving` | **5 min 13 s** | 0 | 0 | [`caos-3.json`](caos-3.json) |

- **Perda e duplicidade.** Nenhuma diferença na reconciliação, e todo identificador emitido nos tópicos está no
  `serving` (caso 3: 7.416 transições e 203 alertas). Nenhuma mensagem se repetiu no Discord.
- **Caso 1.** A captura continuou da posição em que parou, sem refazer o retrato. O alerta "Conector parado"
  disparou 1 min 38 s depois da parada e normalizou 32 s depois da volta (print da rodada das 21:39: `alerta-conector.png`).
- **Caso 2.** O `velocity` voltou do checkpoint 182, o primeiro com a rajada ainda sem alerta, e o alerta saiu uma
  vez. O `serving` ficou idêntico, linha a linha, ao de um replay sem a falha.
- **Caso 3.** Jobs, conector, captura e API voltaram em 34 s; o resto do tempo foi a fila sendo lida. Um
  alerta novo, criado depois da volta, chegou ao Discord.

## Tentativas que não valeram

Foram repetidas do início, depois de corrigida a causa. Os relatórios estão em `caos-*-tentativa-*.json`.

| Tentativa | O que houve | Causa e correção |
|---|---|---|
| Casos 1 e 2, 21:34 | recusados antes da falha | a conferência inicial não dava prazo à captura; agora dá até 2 min |
| Caso 1, 21:39 | voltou em 114 s, mas a conferência não terminou | a leitura esperava um offset que nunca chega em tópico gravado em transação (`connect/reconciliar.py`) |
| Caso 2, 22:25 | "não voltou em 600 s" | os jobs voltaram em 22 s; o teste lia o contador de reinícios na API do Flink, que fica desatualizada quando um TaskManager morre. Agora lê do Prometheus |
| Caso 2, 22:40 | interrompida à mão | mesma causa, já identificada |
| Caso 2, 22:47 | parou antes da falha | **defeito do produto**, descrito abaixo |

## O defeito que o caos revelou

O job `espelho` começou a reiniciar sem parar. O banco recusava um alerta porque o identificador do aparelho, um
UUID, tinha 11 dígitos seguidos, e a trava que impede CPF em claro o confundia com um. Isso acontece com 1 em
cada ~130 aparelhos, e um só bastava para parar a gravação de todos os alertas e transições seguintes.

A migração `S004` corrige a trava sem afrouxá-la para CPF (ADR 014, decisão 19). Assim que ela foi aplicada, o job
voltou sozinho e gravou os 453 eventos que esperavam. O alerta barrado foi enviado depois, pela nova tentativa do
Event Grid.
