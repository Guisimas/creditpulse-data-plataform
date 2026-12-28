# Runbook de operação

O que fazer quando um alerta do Grafana dispara. Cada alerta aponta para uma seção daqui. O painel
"Saúde do pipeline" e os alertas ficam em `http://127.0.0.1:3000` (`make observabilidade-up`).

## Lag alto

**Sintoma**: o alerta "Lag alto" dispara: um job do Flink tem 1.000 mensagens ou mais por ler há 5
minutos.

## Conector parado

**Sintoma**: o alerta "Conector parado" dispara: o conector do Debezium ou a tarefa dele está fora de
`RUNNING`, ou o Kafka Connect não responde, há 1 minuto.

## DLQ crescendo

**Sintoma**: o alerta "DLQ alta" dispara: mais de 0,5% dos eventos lidos nos últimos 5 minutos foram
reprovados.

## Carga diária atrasada

**Sintoma**: o alerta "Carga diária atrasada" dispara: passou das 8h de Brasília e não há carga do dia.

## Slot de replicação

**Sintoma**: o alerta "Slot crescendo" dispara: o slot segura 768 MiB de WAL ou mais no Postgres.

## Job do Flink

**Sintoma**: o alerta "Job do Flink fora do ar" ou "Checkpoint atrasado" dispara: falta um dos sete
jobs, ou algum está há mais de 60 segundos sem concluir um checkpoint.
