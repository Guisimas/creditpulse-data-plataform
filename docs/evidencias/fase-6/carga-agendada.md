# Carga agendada no `cron`

Execução de 01/01/2027, disparada pelo `cron` da VM, sem comando manual. Horários de Brasília.

O horário do projeto continua 05:00 (`make carga-agendar`). Neste teste o responsável pelo projeto decidiu não
esperar a madrugada, e a linha do `cron` foi criada com `HORA=00:05`. O caminho exercitado é o mesmo: `cron`,
orquestrador, firewall, job no Databricks e gravação. O que não foi observado é uma execução às 05:00.

| Horário | O que aconteceu |
|---|---|
| 31/12, 23:04 | agendamento criado e sessão curta do simulador (10 min, 10 dias simulados), para haver dia novo |
| 00:05 | o `cron` dispara `make carga-diaria` |
| 00:05:14 | regra do firewall aberta e job disparado |
| 00:08:21 | carga concluída |
| 00:08:47 | regra do firewall fechada, depois de 220 s |

- **Prazo**: concluída às 00:08 de 01/01, antes das 8h do mesmo dia. Pela duração medida (3 a 7 min), uma carga
  que começa às 05:00 tem quase 3 h de folga.
- **Incremental**: leu só os 10 dias novos, de 06/05 a 15/05/2026, e levou 155 s no job (352 s na primeira carga,
  com 125 dias).
- **Saída**: 28.617 notas de PD em 15/05/2026. Safra e roll rate ficaram intactas (408 e 470 linhas), porque
  nenhum mês terminou nesses dias.
- **Conferências refeitas**: safra com outro sorteio ([json](safra-conferir-agendada.json)), roll rate
  ([json](roll-rate-conferir-agendada.json)) e versão do PD ([json](pd-conferir-agendada.json)), sem divergência.
- **Firewall**: nenhuma regra `databricks-carga-*` no servidor depois da carga, conferido pelo Azure CLI.

Painel depois da carga: [`painel-carga-agendada.png`](painel-carga-agendada.png). Log do `cron`:
[`logs/carga-diaria.log`](logs/carga-diaria.log); do job:
[`logs/carga-agendada-job.log`](logs/carga-agendada-job.log).
