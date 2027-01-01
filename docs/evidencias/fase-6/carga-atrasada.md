# Carga diária atrasada, pelo runbook

Exercício de 31/12/2026, seguindo [`docs/runbook.md`](../../runbook.md#carga-diaria-atrasada). Horários de
Brasília. O atraso foi real: já passava das 8h e nenhuma carga tinha rodado no dia. A cobrança foi ligada com
`CARGA_DIARIA_INICIO=2026-12-31`.

| Horário | O que aconteceu |
|---|---|
| 22:30:14 | monitor recriado com a cobrança ligada |
| 22:30:40 | o alerta "Carga diária atrasada" dispara ([alerta](alerta-carga-atrasada.png), [painel](painel-carga-atrasada.png)) |
| 22:42 | o primeiro treino falha; sem modelo em uso, a carga não é iniciada ([`treino.md`](treino.md)) |
| 22:54 | passo 1 da ação: o treino conclui e há modelo em uso |
| 22:54:59 | passo 2: `make carga-diaria` |
| 22:55:10 | regra do firewall aberta e job disparado |
| 23:01:37 | carga concluída: 125 dias lidos, 28.543 notas de PD, 408 linhas de safra e 470 de roll rate |
| 23:01:44 | regra do firewall fechada, depois de 401 s |
| 23:02:10 | o alerta normaliza ([painel](painel-carga-normalizada.png)) |

Da execução do comando ao alerta normal: 7 min 11 s. `make carga-status` no fim: execução `concluida`, nenhum
run ativo e nenhuma regra `databricks-carga-*` aberta. Log do job:
[`logs/carga-atrasada-job.log`](logs/carga-atrasada-job.log).

O procedimento funcionou como está escrito, inclusive o passo do modelo ausente.

Nos dois prints, "Ponta a ponta, p95" aparece fora da meta (23,4 s): é a última amostra antes de o simulador
parar, às 20:43, e não muda mais sem tráfego. Nas 2 h ao vivo, o p95 foi de 8,9 s
([`latencia-e2e.json`](latencia-e2e.json)).
