# ADR 012 — Processamento em streaming (fase 3)

- **Status**: proposto. Vira aceito quando as validações na nuvem estiverem registradas em
  `docs/evidencias/fase-3/`.
- **Data**: 2026-12-13

## Contexto

A fase 3 liga o Flink aos tópicos de captura da fase 2. Ele valida cada evento, mantém a posição
de cada contrato e da carteira, detecta alertas, grava o banco `serving` e arquiva o histórico em
Parquet no ADLS. As decisões abaixo não decorrem diretamente dos requisitos, e uma fase futura precisa
conhecê-las para não desfazê-las por engano.

## Decisões

### 1. Desvio parcial do ADR 002: Java DataStream no `validador` e na `posicao`

O ADR 002 previa Flink SQL. Dois jobs são Java DataStream (`flink/src/main/java/`):

- o `validador`, que decodifica bytes Avro de schemas que evoluem (DQ-01), espera a referência
  órfã por tempo de processamento (DQ-06) e manda para a DLQ os bytes originais com os cabeçalhos;
- a `posicao`, cuja transição de faixa é atômica por transação do banco (decisão 4).

Os outros cinco são scripts SQL em `flink/sql/`, executados pelo mesmo jar (`ExecutorSql`):
`carteira`, `velocity`, `concentracao`, `espelho` e `arquivamento`. O executor substitui
`${variavel}` a partir de `flink/config/regras.toml` e de uma allowlist do ambiente, registra as
funções (`evento_id`, `alerta_id`, `mascarar_cpf`, `faixa_de`, `json_texto`) e aceita a
pseudo-instrução `TEMPO DE EVENTO`. Essa instrução redeclara o tempo de evento e a marca d'água
de uma visão depois de um join regular, o que o Flink SQL 1.20 não faz sozinho.

Um job Java novo só se justifica quando o SQL não expressa a regra. A regra padrão continua
sendo a do ADR 002.

### 2. Tópicos `valido.*` e `interno.*`

O `validador` é o único leitor de `cdc.core.*`. Ele escreve o registro achatado de cada tabela,
com os metadados de origem (`op`, `lsn`, `commit_em`, `dia_simulado`, tópico, partição e offset),
em `valido.core.<tabela>`. Os contratos ficam em `contracts/valido/` e são gerados por
`make contratos-gerar` a partir dos de captura; o CI confere que estão em dia.

Os tópicos `interno.*` ligam os jobs entre si, por exemplo a posição para a carteira. Eles não
são contrato para fora do Flink. Os `valido.*` e `interno.*` são gravados com garantia
at-least-once, e os consumidores deduplicam por chave. Os `credito.*` (domínio) são exactly-once,
com transação do Kafka e leitura `read_committed`.

### 3. O `espelho` é o único escritor das tabelas de domínio no `serving`

As transições de faixa e os alertas são publicados em `credito.contrato.faixa_atraso.v1` e
`credito.alerta.v1`. Só o job `espelho` os lê e grava em `serving.transicao_faixa` e
`serving.alerta`, por visões de entrada com `ON CONFLICT DO NOTHING`. Os ids são determinísticos
(UUID v5 sobre a entidade e a janela), então reprocessar não duplica.

Um alerta que viola o contrato de domínio vai para `dlq.dominio` com a regra `DOMINIO`, e não ao
tópico. O job `teste_dominio`, desligado por padrão, existe só para exercitar esse caminho.

### 4. Transição atômica por transação e linha de base sem transição

A `posicao` aplica juntos os eventos da mesma transação do banco (`tx_id`) antes de avaliar a
faixa. Com isso, um pagamento que quita a parcela e atualiza o saldo não gera uma transição
intermediária falsa.

O retrato inicial (`op = r`) só monta a linha de base e não emite nenhuma transição. Uma
transição só existe quando um fechamento do calendário ou um evento ao vivo muda a faixa.

### 5. Dia simulado

Cada evento recebe o `dia_simulado`: o menor dia fechado do calendário operacional cujo
fechamento é posterior ao commit do evento, ou o dia aberto se nenhum for. A partição do arquivo
(`data=AAAA-MM-DD`) e as janelas de negócio usam esse dia, nunca o relógio real.

O `cliente.criado_em` é preenchido pelo relógio real do banco (`DEFAULT now()`), por isso não
serve para join temporal por tempo de evento. A `concentracao` e o `velocity` buscam o cliente com
dedup por tempo de processamento e reancoram o tempo de evento com `TEMPO DE EVENTO`.

### 6. Regra de concentração emendada

A regra original comparava a participação de um segmento (UF e modalidade) na carteira inteira. Ela
foi emendada em 2026-12-13 para comparar originações. A participação recente
(`janela_recente_dias`) é comparada com a habitual (`janela_habitual_dias`), com uma razão mínima
e um número mínimo de contratos. O simulador ganhou a seção `[concentracao_ao_vivo]`, que concentra
originações num segmento por um período para que o alerta seja reproduzível. O retrato não gera
alerta.

### 7. Identidade do Flink no ADLS

O storage não aceita chave compartilhada. O Terraform (`infra/terraform/modules/identidade_flink/`)
cria o aplicativo e o service principal do Flink, com o papel Storage Blob Data Contributor só no
container `bronze`. A senha vence em 90 dias e é renovada pelo `make infra-up` seguinte ao
vencimento; o `make env` avisa a 15 dias do vencimento.

A senha vai só para o Key Vault (`flink-sp-segredo`), e o `make env` a leva para o `.env`. O
compose a entrega ao Flink como configuração OAuth do ABFS, e ela nunca aparece nos argumentos de
submissão dos jobs.

O arquivo é exactly-once: os arquivos rolam no checkpoint e a partição recebe `_SUCCESS` 2 min
depois. A coluna `sessao_id` (início do job) separa o retrato repetido de cada sessão.

### 8. Memória e Grafana fora do perfil padrão

O jobmanager passou a 1.152 MB e o taskmanager a 2.688 MB (8 slots, memória gerenciada em 40% para
o RocksDB). O Grafana foi para o perfil `observabilidade` até a fase 5. A soma dos limites com o
simulador fica em ~7,9 GiB, no teto do princípio IX. O pico real medido por `make memoria` fica
em `docs/evidencias/fase-3/memoria.json`.

### 9. Validação na nuvem numa VM temporária

A stack local da fase 3 soma ~7,9 GiB de limites (decisão 8). A máquina de desenvolvimento tem
5,9 GB de RAM, e o Docker recebe 2,8 GiB, então nem a integração com o Flink cabe nela. A validação
com evidências rodou numa VM Linux temporária no Azure, na mesma região do banco, para não
distorcer a latência:

- tamanho `Standard_D4s_v4` (4 vCPUs, 16 GB). O `D4as_v5`, o `D4s_v5` e o `B4ms` estavam sem
  capacidade na região;
- resource group próprio (`rg-creditpulse-validacao`), apagado ao fim da validação;
- SSH aberto só para o IP do operador;
- o IP da VM foi liberado no firewall do Postgres e do storage pelo `az`, fora do Terraform. A
  mudança some no `make infra-down`.

A stack continua desenhada para uma máquina de ~8 GB livres. Rodar numa VM foi só uma necessidade
da primeira sessão de validação (14/12), que terminou com a VM e o ambiente apagados e a decisão
12 em aberto.

A partir de 14/12 a validação segue na máquina de desenvolvimento, que passou a ter 15,7 GB de RAM
(o Docker recebe 7,6 GiB), sem recriar a VM. A integração usa a pilha descartável dos testes (o
Postgres em contêiner no lugar do Azure). A memória é o limite: com o Windows e os aplicativos
abertos, sobram ~2 GB livres, e uma execução da integração do Flink foi interrompida por falta de
memória.

A segunda sessão na nuvem (14/12, à noite) recriou o ambiente com `make infra-up` (sem a VM) e
rodou a stack nesta máquina, contra o Postgres e o ADLS no Azure. A máquina sai para a internet por
dois IPs públicos que se alternam, e o `make env` foi barrado pelo cofre com o segundo. Os dois
foram liberados no cofre, no Postgres e no storage pelo `az`, fora do Terraform (a mudança some no
`make infra-down`). Nessa configuração, a latência ponta a ponta inclui a ida e volta pela
internet até `brazilsouth`, o que a VM na mesma região evitava.

### 10. Watermark que avança com o fluxo parado

O `withIdleness` do Flink só marca a fonte como ociosa e não avança o watermark. Como o
`DiaSimulado` espera o watermark passar do `commit_em` de cada evento, o retrato (todo com o mesmo
instante) e o fim de cada rajada ao vivo ficavam retidos para sempre. Os jobs Java usam
`AvancoOcioso`: depois de 30 s sem eventos, o watermark anda com o tempo de processamento. O
`commit_em` é do relógio do banco, que anda junto, e isso é mecanismo de progresso, não regra de
negócio.

### 11. Prazo do DQ-06 em tempo de evento

O validador espera a referência de um evento (o contrato de uma parcela, por exemplo) por
`dq.espera_referencia_min`. Com o prazo em relógio real, a primeira sessão na VM mandou ~124 mil
eventos válidos do retrato para a `dlq.cdc`: o validador ficou mais de 5 min atrás na fila, e a
referência ainda não tinha sido lida. Agora o prazo é `commit_em + espera`, medido pelo watermark.
Durante o backlog ele não corre. Com a fila vazia, o `AvancoOcioso` faz o watermark andar com o
relógio, e o órfão de verdade vai para a DLQ cerca de 5 min depois, como antes. Um evento
reprocessado com `commit_em` antigo e sem referência vai para a DLQ logo. Os testes com poucos
dados não pegavam o problema: o backlog nunca passava do prazo.

### 12. Retrato em volume cheio: paralelismo, temporizadores, checkpoints e watermark

No retrato completo (~800 mil eventos), o validador libera um temporizador por evento quando o
watermark passa o instante do retrato. Com estado e temporizadores no RocksDB, ficou em ~460
eventos/s, o disparo segurava os checkpoints até expirarem, e com 0 falhas toleradas o job
voltava do checkpoint anterior e refazia o mesmo disparo. Mudanças: temporizadores na heap,
checkpoint não alinhado com temporizadores interrompíveis (FLIP-443), tempo limite de 30 min com 3
falhas toleradas e validador com paralelismo 3 (10 slots no taskmanager).

Na sessão de 14/12 na VM, ~6 h depois do retrato, sem DLQ e com atraso de consumo zero, o serving
tinha ~17 mil de ~31 mil contratos, e `valido.core.contrato` tinha ~9,5 mil mensagens. Parte dos
eventos ficou retida dentro do validador, à espera de um watermark que não andava mais.

**Causa (encontrada em 14/12, na máquina local).** Duas falhas no gerador `AvancoOcioso`, usado
por todos os jobs Java:

1. *Watermark parado depois de um reinício sem tráfego novo.* O gerador não vai para o checkpoint.
   Uma subtarefa que passava 30 s sem nenhum evento desde o (re)início se marcava ociosa
   (`markIdle`). Com o retrato já lido e o simulador parado, todas as subtarefas da fonte ficavam
   ociosas depois de um reinício (os checkpoints que expiravam no disparo em bloco provocavam
   reinícios), e o Flink não avança o watermark de um operador com todas as entradas ociosas. Os
   eventos restaurados no estado do `DiaSimulado` esperavam para sempre: é o quadro da VM.
2. *Watermark atrasado pela idade do backlog.* Parada, a fonte avançava `máximo + (parado − 30 s)`,
   ancorada no último `commit_em` visto. Depois de ler um backlog antigo (o retrato processado por
   ~30 min, ou capturado minutos antes da subida dos jobs), o watermark andava com o relógio, mas
   atrasado pela idade do backlog, e cada evento ao vivo esperava esse atraso inteiro para sair do
   validador e da posição. Na suíte local de 14/12, três testes de integração falharam por isso
   (`test_pagamento_…`, `test_contrato_que_cruza_31_dias_…`, `test_dq06_reprocessado_…`): o evento
   ao vivo não chegava ao serving em 2–3 min.

**Correção.** Parada por 30 s (ou sem nenhum evento desde o nascimento do gerador), a fonte emite
`max(máximo − atraso, agora − 30 s)`, ancorada no relógio, e nunca se marca ociosa. O
`commit_em` é o relógio do banco e a captura leva bem menos que 30 s, então um evento que ainda vá
chegar fica acima desse watermark. Ao vivo, o valor é o mesmo da regra anterior. O risco conhecido
é o de antes, um pouco maior: uma subtarefa sob contrapressão, sem emitir eventos por mais de
30 s, adianta o watermark, e o backlog dela passa a ser processado sem espera (atrasado, não
descartado). Testes: `AvancoOciosoTest` (as duas falhas) e
`test_evento_retido_sai_depois_de_retomar_sem_trafego_novo` em `flink/tests/test_streaming.py`
(evento retido no validador, parada com savepoint sem drenar e retomada sem tráfego novo).

**Situação.** Com a correção, em 14/12: `mvn -B verify` verde (124 testes; o
`ConcentracaoSqlTest` falhou uma vez e passou em duas repetições, ver abaixo) e a integração do
Flink verde, 10 de 10 em 24 min (`test_streaming`, `test_streaming_arquivo` e
`test_streaming_dlq`, na ordem do `make test`). A reprodução em volume cheio está registrada
abaixo.

**Reprodução em volume cheio (14/12, máquina local).** Mesma pilha dos testes, com o histórico do
tamanho padrão (30.076 contratos, ~830 mil eventos de captura) e os quatro jobs da carteira. Só a
correção do watermark não bastou: `valido.core.contrato` parou em 15.609 de 30.076, sem DLQ, o
mesmo quadro da VM. O thread dump e a API do Flink mostraram um impasse do checkpoint não alinhado
com temporizadores interrompíveis (FLIP-443, experimental no 1.20), que esta decisão tinha ligado:

- o checkpoint 3 do `validador`, disparado 52 s depois da subida, ficou pendente sem nenhuma
  confirmação (0 de 12 subtarefas, nem as fontes), enquanto os checkpoints 1 e 2 (não alinhados)
  concluíram em ~1 s;
- dois dos três `dia simulado` ficaram parados dentro do `onTimer`, à espera de buffer de rede
  (`LocalBufferPool.requestMemorySegmentBlocking`), com 100% de contrapressão;
- os `referências` e os sinks ficaram ociosos, sem receber nada.

Duas mudanças, em 14/12:

- **Checkpoint alinhado.** As duas opções foram desligadas. No alinhado não há esse impasse; o pior
  caso é o checkpoint demorar enquanto um disparo termina, coberto pelo tempo limite de 30 min com
  3 falhas toleradas.
- **Um temporizador ativo por chave, e o `DiaSimulado` por balde.** A raiz do disparo em bloco era
  um temporizador e uma lista por linha: ~800 mil no `DiaSimulado` e ~640 mil no
  `EstadoContrato` da `posicao`, todos vencendo quando o watermark passava o retrato. Agora o
  `DiaSimulado` é particionado por balde (hash da chave de negócio em 64 grupos; a mesma chave cai
  sempre no mesmo balde, então a ordem por chave se mantém), e os dois operadores guardam um único
  temporizador ativo por chave, no menor `commit_em` pendente (estado `proximo`), trocado quando
  chega um evento mais antigo e reagendado a cada disparo. O retrato passa a disparar 64
  temporizadores no validador e ~30 mil na posição. Teste:
  `DiaSimuladoTest.umTemporizadorPorBaldeLiberaCadaEventoNaSuaVez`.

O paralelismo 3 do validador, os temporizadores na heap e o tempo limite de 30 min ficam. Com 64
temporizadores, a heap deixa de ser um custo relevante.

**Resolvido (14/12).** Com as três correções (watermark, checkpoint alinhado e temporizador por
chave), o retrato em volume cheio (831.248 eventos) reconciliou com diferença zero em ~17 min:
DLQ vazia, nenhum reinício e nenhum checkpoint com falha. O gargalo restante é o `estado do
contrato` da `posicao`, que roda com paralelismo 1 e fica 100% ocupado durante o retrato.
Evidência: [`docs/evidencias/fase-3/decisao-12-volume-cheio.md`](../evidencias/fase-3/decisao-12-volume-cheio.md).

Duas observações da integração. Com os módulos em outra ordem (o arquivo depois da DLQ), o
`arquivamento` caiu por `OutOfMemoryError` de heap: os 8 min de simulador ao vivo da DLQ, com dia
simulado de 2 s, abrem centenas de partições Parquet (uma por tabela e dia) no mesmo ciclo de
checkpoint. No ritmo padrão do simulador isso não acontece, mas é um limite do arquivo a acompanhar
na fase 5. Na mesma execução, dois testes da DLQ falharam com o operador `estado do contrato` da
`posicao` parado; rodados sozinhos e na ordem normal, passaram. Os testes de integração passaram a
imprimir, numa falha, o watermark por entrada, a contrapressão e as threads de tarefa de cada job.

**Fora desta decisão.** Os jobs SQL usam `table.exec.source.idle-timeout` (fonte ociosa no
sentido do Flink). Com todas as fontes ociosas, só deixam de fechar as janelas por tempo (velocity,
OVER de 24 h, commit de partição do arquivo), o que é o comportamento esperado; nada fica retido
no meio do caminho como no validador. O `ConcentracaoSqlTest` é intermitente por outro motivo: o
`concentracao.sql` atribui o tempo de evento depois de um JOIN regular contrato × cliente, e, se o
watermark dos contratos passar antes de a linha do cliente chegar, as linhas saem do JOIN
atrasadas e a janela as descarta. O teste passou a entregar os contratos depois dos clientes, como
o validador faz ao vivo (o DQ-06 segura o contrato até o cliente existir). No retrato, porém, os
dois tópicos são lidos em paralelo e o risco continua: contratos antigos podem sair da base
"habitual". Fica para a fase 5, junto com o desempenho do job (ver abaixo).

### 13. Ao vivo por 2 h na VM: buffer do ADLS, disco e paralelismo da `posicao`

A validação de 15/12 voltou à VM da decisão 9, porque a janela ao vivo de 2 h com os 7 jobs não
cabe na máquina de desenvolvimento. Seis rodadas pararam antes do fim, cada uma por um motivo:

- **Memória direta do TaskManager.** O sink Parquet no ADLS montava os blocos de upload em
  `ByteBuffer` direto (`fs.azure.data.blocks.buffer: bytebuffer`), e por padrão ficam até 20 blocos
  de 8 MB por arquivo aberto. Cinco minutos depois de abrir a janela ao vivo apareceu
  `OutOfMemoryError: Direct buffer memory`: o `arquivamento` falhou e a `posicao` e o `validador`
  caíram. Os blocos passaram para o heap (`array`), com no máximo 2 em upload e 4 MB cada (pior
  caso de ~72 MB). O buffer em disco continua fora de questão, porque o plugin do Flink não traz o
  sistema de arquivos `file` do Hadoop.
- **Disco da VM.** No StandardSSD de 64 GB (~500 IOPS), a compactação do RocksDB e os checkpoints
  dos 7 jobs esgotaram o disco, e o RocksDB passou a travar as escritas da `posicao`. A VM passou a
  usar Premium SSD de 256 GB (P15, 1.100 IOPS). É um limite da VM, não do pipeline.
- **Vazão da `posicao`.** Mesmo com o disco novo, a `posicao` não acompanhou o ritmo padrão:
  cada fechamento (um por minuto) gera um tique por contrato ativo, de 30 a 40 mil, e o
  recálculo de todos levava de 80 a 117 s com paralelismo 1. O atraso cresceu sem limite (183 mil
  mensagens no fim da janela) e a latência ponta a ponta ficou com p95 de 1.596 s, contra a meta
  de 10 s. O `estado do contrato` e as saídas dele passaram a paralelismo 3; a fonte, o
  enriquecimento por UF e os tiques continuam em 1. A chave é o contrato, então a ordem por
  contrato não muda, e o `carteira` lê `interno.posicao_contrato` (3 partições) como upsert, sem
  janela de tempo. O TaskManager passou a 12 slots (são 11 em uso).
- **Vazão do `carteira`.** Com a `posicao` em dia, o gargalo passou para o `carteira`: cada
  fechamento publicava 30 a 40 mil posições em `interno.posicao_contrato`, e a parte de features
  por cliente (agregação por cliente e dois JOINs) não acompanhou. O atraso cresceu ~26 mil
  mensagens por minuto, com a CPU da VM (4 vCPUs) saturada. A `posicao` continua gravando todo
  contrato em `serving.posicao_contrato` a cada fechamento (a `data_referencia` segue atual), mas só
  publica no tópico interno quando muda um campo que o `carteira` agrega: cliente, modalidade, UF,
  safra, saldo, dias de atraso, faixa, provisão, status ou parcelas abertas. Num contrato em dia, o
  tique só muda a data de referência, que o `carteira` não usa.
- **RocksDB da `posicao`.** Com os dois ajustes acima, o atraso parou de crescer, mas os
  checkpoints da `posicao` passaram a levar de 7 a 11 min. A cada fechamento, ~35 mil
  temporizadores disparam juntos, cada um com ~5 escritas de estado. Com a memória gerenciada
  dividida por 12 slots (~68 MB por slot), o RocksDB parava as escritas à espera de flush
  (`Stopping writes because we have 2 immutable memtables`, mais de mil vezes por subtarefa), e a
  barreira do checkpoint esperava o fim da rajada. Com isso, os alertas e as transições
  (EXACTLY_ONCE, publicados no checkpoint) atrasavam minutos. Guardar o estado na heap não serviu:
  ele ocupou 123 MB serializados e derrubou o `arquivamento` e o `espelho` por `Java heap space`.
  A solução foi tirar as escritas do tique. Ele deixou de entrar no buffer (4 escritas por
  contrato) e virou só um temporizador no `commit_em` do fechamento. Os temporizadores ficam na
  heap, e um repetido no mesmo instante é o mesmo temporizador. No disparo, a posição é
  recalculada, mas o estado só é gravado se a faixa ou um campo do `carteira` mudar, então um
  contrato em dia não custa nenhuma escrita por fechamento. O disparo só vale como tique se o
  instante for o de um fechamento, se nenhum fechamento mais novo já tiver passado pelo watermark
  e se nenhum grupo de eventos igual ou mais novo já tiver sido aplicado (`ultimo-grupo`, gravado
  só por evento do banco). Assim, um tique repetido e atrasado nunca volta a posição de dia.

Evidência: [`docs/evidencias/fase-3/falhas-validacao-vm.md`](../evidencias/fase-3/falhas-validacao-vm.md).

### 14. Rodada 8: subida, medida do atraso e memória do RocksDB

A rodada 8 (18/12) foi a primeira com o tique sem escrita de estado na janela ao vivo. Ela levou a
três ajustes:

- **Subida com fonte limitada.** O `concentracao` tem uma fonte `VALUES` (os segmentos), que
  termina logo depois de subir e fica FINISHED com o job em RUNNING. `make streaming-up` esperava
  todos os operadores em RUNNING, então nunca terminava, e o `espelho` e o `arquivamento` não eram
  submetidos. Agora a espera aceita operadores em FINISHED, desde que o job esteja em RUNNING e
  pelo menos um operador também esteja.
- **Atraso de consumo medido pelo leitor.** O atraso por grupo `flink-*` compara o fim do
  tópico com o offset commitado, e o Flink só commita o offset quando um checkpoint termina. Por
  isso essa medida inclui até um intervalo de checkpoint de tráfego que já foi processado. Ao vivo,
  o `validador` aparecia com ~1.700 mensagens sem ter nada para ler, e o `carteira` com ~20 mil,
  porque os checkpoints dele levavam até 280 s. O atraso de consumo passa a ser medido pelo
  `pendingRecords` das fontes Kafka, a métrica do próprio leitor: o que ainda não foi lido do
  tópico. `flink.operar status` mostra as duas medidas (`atraso` e `pendentes`; no JSON,
  `atraso_mensagens` e `pendentes_fonte`). A reconciliação continua esperando o offset commitado
  zerar, que é a condição mais rígida.
- **Memória do RocksDB por slot.** Ao vivo, o `carteira` recebia só ~2.500 mensagens por minuto,
  mas a `OverAggregate` das propostas e o JOIN final de `serving_cliente_features` ficavam 100%
  ocupados com a CPU ociosa. Eles estavam presos em `RocksDB.put`. Pelo `bpftrace`, a única
  thread de flush do processo (`rocksdb:high0`, para as 46 instâncias) fazia ~68 flushes de
  memtable por segundo. Cada flush faz um `fsync` e dois `fdatasync`, e a thread passava ~95% do
  tempo em `jbd2_log_wait_commit`. Os checkpoints explicam ~5 flushes por segundo; o resto vinha da
  memória: com 0,4 de memória gerenciada dividida por 12 slots e metade dela para memtables, cada
  slot tinha ~35 MB de memtable para todos os operadores do job. Remontar o disco sem `discard` não
  mudou o quadro. O ajuste não muda o limite do contêiner, que entra na soma de ~8 GB do
  princípio IX:
  - memória gerenciada passa a 0,55 (o heap do TaskManager cai de 896 para ~590 MiB, e o uso
    medido ao vivo foi de 287 MiB);
  - `state.backend.rocksdb.memory.write-buffer-ratio: 0.7`;
  - `state.backend.rocksdb.thread.num: 8`, o que dá 2 threads de flush.

  Ainda falta validar esse ajuste numa janela ao vivo de 2 h (`docs/evidencias/fase-3/retomar-validacao.md`).

### 15. Ordem das propostas e tolerância do `velocity` e do `carteira`

Na rodada 8, 7,4% das propostas chegaram a `valido.core.proposta` com mais de 1 min simulado de
atraso dentro da partição. O `DiaSimulado` solta cada balde inteiro quando o watermark avança, sem
ordem entre baldes. Com 1 dia em 60 s, um salto de 1 s do watermark mistura 24 min simulados. Dois
ajustes:

- as propostas vão para um balde por partição de origem, e cada partição sai do `DiaSimulado` na
  ordem do commit;
- o watermark sobre `criado_em` passa de 1 para 60 min simulados (`watermark.proposta_atraso_min`),
  porque as propostas ainda são redistribuídas por cliente depois do `DiaSimulado`. O custo é de
  ~2,5 s reais no alerta e nas features do cliente. O p95 da latência mede só a `posicao`, então não
  muda.

Num ensaio com as visões do `velocity` e 30 rajadas, a entrada em ordem detectou 30. Embaralhada em
blocos de 24 e de 48 min, detectou 26 e 20 com 1 min de tolerância, e 30 com 60 min.

**Em aberto:** a desordem não explica sozinha a rodada 8, que detectou 5 de 34. A rajada de 26/02/2027
disparou nas janelas que terminam das 19:07 às 19:09, mas não na das 19:10, que contém as mesmas 5
propostas. Em 19/12, o teste de integração `test_streaming_velocity.py` confirmou que este ajuste não
resolve: 0 de 21 rajadas com ele, contra 2 de 21 sem ele. A causa principal está na decisão 16.
O ajuste fica: com a decisão 16 aplicada, o ensaio embaralhado continua perdendo rajadas com 1 min
de tolerância.

### 16. Temporizadores dos jobs SQL no RocksDB

A decisão 12 pôs os temporizadores na heap (`state.backend.rocksdb.timer-service.factory: HEAP`)
para todos os jobs, e não só para o `validador`. Com o RocksDB e os temporizadores na heap, as
janelas do Flink SQL 1.20 perdem quase todos os disparos, sem erro, sem descarte por atraso e sem
reinício: a rajada de 26/02/2027 da rodada 8 disparou de 19:07 a 19:09, e não às 19:10, com as
mesmas 5 propostas na janela.

Reprodução (19/12, máquina local, só a JVM, sem Docker), com as visões do `velocity`, 24 rajadas e a
entrada em ordem:

| Estado e temporizadores | Rajadas detectadas |
|---|---|
| heap (padrão dos testes até aqui) | 24 de 24 |
| RocksDB, temporizadores no RocksDB, com checkpoint | 24 de 24 |
| RocksDB, temporizadores na heap, com ou sem checkpoint | 0 de 24 |

Mudanças:

- `Ambiente.configuracaoSql` devolve a configuração comum com os temporizadores no RocksDB, e o
  `ExecutorSql` passa a usá-la. Os jobs Java (`validador`, `posicao`) seguem com a heap: as
  chaves deles são objetos imutáveis, e os testes deles passam assim.
- Os testes SQL (`SqlTeste`) rodam com a configuração de produção. Antes rodavam com o estado
  padrão na heap e não viam o problema. Com a configuração antiga, dois testes do `velocity` falham.

Todos os jobs SQL com janela ou temporizador estavam expostos: `velocity`, `concentracao` (o que
também explica o alerta de concentração ausente na rodada 3), a janela OVER de 24 h do `carteira` e
o `arquivamento`. Falta validar numa janela ao vivo.

### 17. Escrita do serving em lote de várias linhas e métricas da janela

Na rodada 8, o p95 da latência foi de 17,8 s. 97% das amostras são fechamentos de dia: a cada
minuto ao vivo, os ~30 mil contratos ativos são regravados em `serving.posicao_contrato` (a medição
conta cada um). Os fechamentos tiveram p50 de 9,1 s e p95 de 17,8 s, cerca de 19 s para
regravar os 30 mil. Só na JVM, o recálculo de 10 mil contratos levou de 0,2 a 0,3 s por subtarefa,
então o cálculo da `posicao` não é o gargalo. A suspeita é a escrita: o sink JDBC mandava um
`INSERT ... ON CONFLICT` por linha a um Postgres B1ms (1 vCore), o mesmo do simulador e do
Debezium. A rodada não guardou métricas do banco nem do Flink que confirmem isso.

Mudanças:

- `SinkServing` e `GravadorServing` substituem o `JdbcSink` da posição. O lote segue igual (até
  500 linhas ou 1 s, 5 tentativas com espera crescente, gravação no checkpoint), mas vai ao banco
  num único INSERT de várias linhas. Dentro do lote fica só a última posição de cada contrato: o
  Postgres recusa a mesma linha duas vezes num comando com ON CONFLICT. Isso não muda o resultado,
  porque a ordem por contrato vem da chave do `estado do contrato`, e o sink tem o mesmo
  paralelismo, sem redistribuição. É escrita em lote dentro do streaming: nenhuma linha espera
  mais que antes.
- O sink publica `servingLinhas`, `servingLotes`, `servingMsGravando` e `servingUltimoLoteMs`.
- `make metricas-janela` (`flink.metricas`) roda junto com a latência na `sessao1`. A cada 15 s,
  guarda o tempo ocupado e a contrapressão de cada vértice dos jobs, os contadores do sink e, no
  Postgres, as linhas e os commits por segundo de cada banco e as sessões ativas por tipo de
  espera.
- `make metricas-postgres JANELA=docs/evidencias/fase-3/latencia-e2e.json` (`infra.metricas_postgres`)
  baixa do Azure Monitor a CPU, os créditos de CPU, a memória e a E/S do Postgres na janela. Roda
  na máquina do operador, antes do `make infra-down`.

O Postgres não muda de tamanho. Se o p95 continuar acima de 10 s, as métricas dizem onde está o
tempo. As próximas opções são encurtar as esperas fixas (o watermark de 2 s no `validador` e na
`posicao` e o lote de 1 s) e, só em último caso, um Postgres maior. Falta validar na VM, inclusive o
comando de várias linhas contra o Postgres real (`flink/tests/test_streaming.py`).

**Resultado na rodada 9 (24/12):** p95 de 14,4 s nas 2 h (17,8 s na rodada 8), ainda acima da
meta. O sink deixou de pesar: 12,2 ms por lote e 3,7% do tempo gravando, sem contrapressão. As
sessões do Postgres raramente estavam ativas, e o Azure Monitor deu CPU média de 16,5% (máximo de
21,3%) sem consumo de créditos: o B1ms não é o gargalo. O tempo ficou no "estado do contrato" da `posicao`
e no JOIN final do `carteira`, que saturam a cada fechamento, numa VM de 4 vCPU, e nas esperas
fixas. Detalhes em `docs/evidencias/fase-3/README.md`. O Postgres não mudou de tamanho; a decisão
sobre o próximo passo fica com o responsável.

### 18. Rajadas do simulador em 9 min, para caber na janela HOP do velocity

Em 24/12, com as decisões 16 e 17 aplicadas, `test_streaming_velocity.py` na VM detectou 20 de 21
rajadas. A perdida (2026-01-08 #1, CPF, 5 propostas) tinha as 5 propostas no tópico validado, os
jobs em RUNNING e os checkpoints em dia. As propostas iam de 13:26:47 a 13:36:01, um intervalo de
9 min 14 s. A janela do velocity tem 10 min e anda de 1 em 1 min, alinhada ao minuto,
então nenhuma janela continha as 5: a de 13:26 a 13:36 tinha 4, e a de 13:27 a
13:37 também.

A janela HOP só garante ver juntas as propostas espalhadas por até `janela - passo` (9 min). O
simulador espalhava cada rajada por até 10 min (`rajadas.janela_minutos_simulados = 10`). As duas
especificações valem sozinhas: o simulador da fase 1 pede "pelo menos 5 em 10 minutos simulados",
e o velocity desta fase pede a janela de 10 min com passo de 1 min. Juntas, deixavam escapar ~4,6% das
rajadas (simulação de Monte Carlo com 200 mil rajadas de 5 a 8 propostas; 0% com 9 min). Nas
rodadas anteriores, esse efeito ficou escondido atrás da perda da decisão 16.

Mudança: `rajadas.janela_minutos_simulados` passou a 9 em `simulator/config/padrao.toml`. Uma
rajada continua com pelo menos 5 propostas em 10 min, e o detector segue a regra sem
mudança. Na conferência (`flink/alertas.py`), a janela da rajada vem da mesma configuração.
`test_toda_rajada_cabe_numa_janela_hop_do_velocity` (`flink/tests/test_alertas.py`) lê as duas
configurações e falha se a janela das rajadas passar de `janela - passo`.

Alternativa não adotada: uma janela exata (`OVER ... RANGE INTERVAL '10' MINUTE PRECEDING`) no
velocity. Ela muda a regra do velocity (passo de 1 min) e o agrupamento por episódio. Fica
para uma revisão da regra, se o negócio quiser pegar rajadas espalhadas por 9 a 10 min.

Dois ajustes na suíte, vistos ao rodar `make test` completo na VM (609 passaram, 1 falhou e
1 erro):

- O velocity sobe só em `test_streaming_velocity.py`, mas lê `valido.core.proposta` desde o
  início, e ali já estão os dias ao vivo dos módulos anteriores (a pilha é da sessão). As rajadas
  desses dias geram 63 alertas legítimos fora da agenda do teste, contados como falsos. O teste
  passou a contar só os alertas a partir do primeiro dia que ele mesmo simula, e imprime os
  outros. Rodado depois de `test_streaming.py` e `test_streaming_dlq.py`: 24 de 24 rajadas, 0
  falsos e 63 alertas de dias anteriores (de 10/01/2026 em diante).
- O erro 409 no teardown ("imagem em uso"), registrado como conhecido na rodada 7: as fixtures
  `pilha` e `captura`, importadas em `flink/tests/conftest.py`, viram uma segunda definição, e a
  suíte completa sobe duas pilhas de captura com a mesma imagem do Connect. No fim, a primeira a
  desmontar tentava apagar a imagem ainda em uso pelo Connect da outra. A segunda pilha é
  necessária: uma tentativa de usar uma pilha só para as duas pastas fez `test_streaming.py`
  falhar, porque herdava o estado dos testes de `connect/tests` (dados ao vivo, Connect derrubado
  e religado, V008). Ficaram as duas pilhas, agora com o motivo escrito no conftest, e a imagem do
  Connect de teste não é mais apagada no fim da sessão (`clean_up=False`; ela é só cache de
  build).

### 19. Atraso de consumo sem os marcadores de transação

Em 24/12, a reconciliação do fim da sessão 1 esperou os 900 s e falhou: todos os grupos estavam em
0, menos o `flink-espelho`, parado em 13 desde o fim do ao vivo. O `espelho` lê
`credito.alerta.v1` e `credito.contrato.faixa_atraso.v1`, gravados por sinks EXACTLY_ONCE, e cada
commit de transação deixa um marcador no fim da partição. O Flink confirma o offset do último
registro + 1, então os marcadores do fim nunca contam como lidos. Na partição 0 de
`credito.contrato.faixa_atraso.v1`, o offset confirmado era 8694 e o fim, 8697. Lida a partir de
8693, mesmo com `read_uncommitted`, a partição devolveu só o registro 8693 e depois o fim: os
offsets de 8694 a 8696 eram marcadores. O atraso de `alto - confirmado` (decisão 14) nunca
zera num tópico transacional sem tráfego novo. Isso também pode explicar, em parte, a
reconciliação do fim da sessão que não zerou na rodada 3.

Mudança: `flink.operar.atraso_por_grupo` (usado por `make streaming-status` e
`make reconciliar-serving`) lê a partição a partir do offset confirmado, com `read_committed`,
quando o resíduo é de até 10 mensagens (`RESIDUO_MARCADORES`). Se chega ao fim sem achar registro,
o resíduo é de marcadores e conta 0. Se acha um registro, ou se a leitura não responde em 10 s, o
atraso é real e conta inteiro. Um resíduo maior conta sempre, sem leitura. O leitor nunca
confirma offset. Teste: `test_atraso_da_particao_nao_conta_marcadores_de_transacao`. Na VM, com o
mesmo Redpanda, o `flink-espelho` passou de 13 para 0.

## O que a fase 5 herda

- Desempenho do job `concentracao` no retrato: na sessão de 14/12 ele foi o último a zerar o
  atraso (~26 min depois do `streaming-up`, contra poucos minutos dos outros), com os dois joins
  regulares ~45% do tempo em contrapressão e checkpoints de até 447 s. O mesmo vale para o operador
  `estado do contrato` da `posicao`: o paralelismo 3 da decisão 13 divide o trabalho por três,
  mas o custo de cada fechamento continua proporcional ao número de contratos ativos. A correção
  do enriquecimento por UF descrita em "Fora desta decisão" entra junto.

- Painel "Saúde do pipeline" com os sete jobs do Flink: estado, uptime, reinícios, duração e
  idade do último checkpoint, atraso de consumo por grupo `flink-*` e taxa de DLQ por regra
  (`flink_taskmanager_job_task_operator_regra_creditpulse_dq_reprovados_total{regra}`, com
  `regra="DQ_01"` etc.; alertas e transições em
  `flink_taskmanager_job_task_operator_creditpulse_{alertas,transicoes}_total`, por `job_name`).
- Alertas operacionais:
  - job do Flink fora de `RUNNING`;
  - checkpoint sem concluir por mais de 2 intervalos;
  - taxa de DLQ acima de 0,5% dos eventos;
  - atraso de consumo acima da meta do SLO (p95 ponta a ponta < 15 s; decisão 20).
- Procedimentos do runbook para cada alerta acima. O README tem a primeira versão do procedimento
  quando um job falha.

## Consequências

- Cada sessão refaz o retrato, e os jobs sobem sem savepoint entre sessões. Dentro de uma sessão,
  o `make streaming-down` para com savepoint e o `make streaming-up` retoma dele.
- O histórico permanente fica no ADLS, por tabela e dia simulado. O caminho analítico precisa
  separar os retratos pelo `sessao_id`.
- A reconciliação (`make reconciliar-serving`) é o critério de pronto de cada sessão: a carteira
  no `serving` igual ao `oltp`, sem duplicidade, e o arquivo igual aos tópicos validados.

### 20. Meta de latência revista para p95 < 15 s

A meta de latência era p95 < 10 s. Na rodada 9 (24/12/2026), com as decisões 16 e 17, ficou em
14,4 s nas 2 h (17,8 s na rodada 8). As métricas mostram onde está o tempo:

- o Postgres B1ms não é o gargalo: CPU média de 16,5%, sem consumo de créditos, sem fila de disco;
  o sink grava em 12 ms por lote;
- 97% das amostras são fechamentos de dia, em que a `posicao` e o `carteira` recalculam a carteira
  inteira e saturam a VM de 4 vCPU;
- as esperas fixas (watermark de 2 s no `validador` e na `posicao`, lote de até 1 s) somam de 3 a
  5 s em todo evento.

**Decisão do responsável (24/12/2026):** a meta passa a p95 < 15 s, com pelo menos 1.000 amostras
em 2 h. O valor de 14,4 s é tratado como limite desta arquitetura (fechamento de dia simulado
recalculando a carteira, com o recurso de validação da fase), não como defeito. `flink/latencia.py`
usa `META_P95_MS = 15_000`. O `latencia-e2e.json` da rodada 9 foi gerado com a meta antiga e traz
`ok: false`; reavaliado com a meta nova, 14.380 ms < 15.000 ms com 3.398.253 amostras, aprova.

**Alternativas não adotadas agora:** encurtar as esperas fixas e uma VM com mais vCPU. Ficam como
otimização para uma fase futura, se a meta de 10 s voltar a ser exigida.
