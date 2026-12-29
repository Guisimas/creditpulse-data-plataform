# Metaspace: recarga dos jobs no mesmo TaskManager

**Causa: o driver do Postgres, carregado de dentro do jar de cada job, fica registrado no
`java.sql.DriverManager` depois que o job termina.** O registro é da JVM inteira e segura todas as
classes do job encerrado. É vazamento, não falta de espaço: aumentar o limite só adiaria a queda.

## Antes da correção (28/12/2026, UTC)

TaskManager no ar desde 05:59, sempre o mesmo processo, sete jobs, limite de 256 MiB (268,4 MB).
Cada recarga para os sete jobs com savepoint e os sobe de volta.

| Carga | Metaspace (MB) | Classes | Coleta completa antes de medir |
|---|---|---|---|
| 1ª | 212,7 | 32.851 | não |
| 2ª | 229,6 | 36.172 | sim |
| 3ª | 265,7 | 41.708 | sim |
| 4ª | processo encerrado às 07:07:59, com `OutOfMemoryError: Metaspace` | | |

Na fase 4 a queda foi na 3ª carga. Aqui houve coleta forçada entre as cargas, o que pode ter adiado a
queda em uma. Os números vêm de dois relatórios: `metaspace-antes-1.json` (1ª e 2ª) e
`metaspace-antes.json`, em que a "carga 1" é a 2ª desta tabela.

## Quem segura as classes

Despejo da memória tirado na 2ª carga, depois de uma coleta completa, e analisado na própria VM com o
Eclipse Memory Analyzer. Em vez de 7 carregadores de classes de jobs havia 10: os 7 no ar e 3 já
fechados. Os três têm um único caminho forte até a raiz da coleta, o mesmo:

```text
ChildFirstClassLoader (fechado)
  <- class org.postgresql.Driver
  <- org.postgresql.Driver
  <- java.sql.DriverInfo
  <- CopyOnWriteArrayList
  <- java.sql.DriverManager.registeredDrivers
```

O `DriverManager` tinha 6 drivers do Postgres: 3 dos jobs no ar e 3 dos encerrados. São os três jobs
que gravam por JDBC (`posicao`, `carteira` e `espelho`). Os outros quatro foram liberados pela coleta.

| Hipótese | Resultado |
|---|---|
| Driver do Postgres no `DriverManager` | **confirmada**: único caminho dos três carregadores |
| Threads do produtor Kafka que sobram | descartada nesta carga: nenhum caminho passa por thread |
| Caches do Avro ou do Hadoop | descartada nesta carga: o `arquivamento` e os jobs só de Kafka são liberados |

## O que a correção precisa garantir

O driver precisa ser carregado uma vez só, pelo carregador do próprio Flink (`/opt/flink/lib`), e sair
do jar dos jobs. A prova é a recarga repetida: seis cargas no mesmo processo, com Metaspace e classes
estáveis a partir da segunda.

## Tentativas que falharam nesta sessão

- O despejo da 1ª carga e a coleta forçada das duas primeiras medições não funcionaram: o `jcmd`
  rodava em outro contêiner e não alcançava o socket da JVM. O `make recarregar-jobs` passou a copiar
  o JDK para dentro do contêiner em execução.
- O despejo automático na falta de memória não foi gerado: as opções da JVM, acrescentadas só na VM,
  chegaram ao processo coladas numa só. A causa já estava no despejo da 2ª carga.

O despejo tem dados e senhas em memória: não saiu da VM e foi apagado depois da análise.

## Depois da correção (28/12/2026, UTC)

Cinco recargas dos sete jobs no mesmo TaskManager (processo 32006, no ar desde 17:34:54), com coleta
completa antes de cada medição e o mesmo limite de 256 MiB. Cada carga fica 320 s no ar antes da seguinte,
para vencer o cache de classes geradas do Flink (5 min).

| Carga | Metaspace (MB) | Classes |
|---|---|---|
| 1ª | 207,0 | 32.190 |
| 2ª | 190,7 | 30.564 |
| 3ª | 173,5 | 28.137 |
| 4ª | 190,3 | 30.491 |
| 5ª | 174,5 | 28.186 |
| 6ª | 191,0 | 30.477 |

Da 2ª para a 6ª, o Metaspace varia +0,15% e as classes, -0,28%; o limite é 5%. A alternância entre dois
patamares não cresce: as cargas pares e as ímpares ficam, cada uma, no mesmo valor. Relatório:
`metaspace-depois.json`.

### O carregador que sobra

Em quase todas as medições há 8 carregadores de classes para 7 jobs, e não 7. Um segundo despejo, tirado mais
de 2 horas depois da última recarga e analisado na própria VM, mostrou um único carregador fechado, com
um só caminho até a raiz:

```text
ChildFirstClassLoader (fechado, 0,87 MB retidos)
  <- ProtectionDomain <- AccessControlContext
  <- Thread "PostgreSQL-JDBC-Cleaner"
```

É a thread de limpeza do driver do Postgres. Há uma por JVM, e ela herda o contexto do job que abriu a
primeira conexão. Por isso segura no máximo um job encerrado, e não um por recarga: na 6ª carga continuava
sendo um só. O teste automático reprova a partir do segundo.

**Medição uniforme.** O teste automático reprovou uma vez na VM (+40%), com o uso alternando entre dois patamares
que não cresciam: ~252 MB nas cargas medidas logo e ~180 MB nas que esperaram 90 s. A coleta agora dura 90 s em
todas, e o limite de 5% não mudou. Repetido na VM e no CI, passou.
