# Validação na VM: rodadas interrompidas (15/12/2026)

Roteiro completo da fase 3 (`validar.sh tudo`) na VM de validação (Standard_D4s_v4, brazilsouth).
As rodadas abaixo não fecharam: a falha de cada uma invalidava a janela ao vivo. Os arquivos de cada
uma estão nas pastas abaixo.

## Rodada 1: falta de memória direta no TaskManager (`falha-oom-1/`)

- Janela ao vivo aberta às 17:32 UTC. A partir de ~17:37, `java.lang.OutOfMemoryError: Direct
  buffer memory` apareceu 14 vezes no JobManager.
- 25 das 28 pilhas alocavam em `AbfsOutputStream.createBlockIfNeeded`
  (`DataBlocks$ByteBufferBlockFactory`): os blocos de upload do sink Parquet no ADLS. As outras
  3 vinham do consumidor Kafka, já sem memória.
- Efeito: `arquivamento` FAILED depois de 10 reinícios. `posicao` caiu na gravação de
  `serving_transicao` e ficou com o checkpoint parado no 44. O `validador` caiu às 18:50.
- Correção (`docker-compose.yml`): `fs.azure.data.blocks.buffer: array` (blocos no heap),
  `fs.azure.block.upload.active.blocks: 2` e `fs.azure.write.request.size: 4194304`.
- Na rodada 2 houve 0 falhas de memória nos primeiros 32 min ao vivo (a rodada 1 caiu aos 5 min).

## Rodada 2: disco da VM no limite de IOPS (`falha-disco-1/`)

- Janela ao vivo aberta às 19:27 UTC. Aos 32 min, `posicao` tinha atraso de 62.873 mensagens,
  crescendo ~2.900 por minuto, e checkpoint 39 (contra mais de 95 nos outros jobs). Um checkpoint
  levou 981 s.
- O operador "estado do contrato" estava 100% ocupado. Em 20 amostras do thread, 17 estavam em
  `RocksDB.put` (travas de escrita do RocksDB) e só 1 no JDBC.
- Disco do sistema (StandardSSD_LRS, 64 GB, E6): 479 a 512 escritas/s, contra o limite de ~500
  IOPS; 84% de uso; `/proc/pressure/io` com `full avg60=22%`. O TaskManager escrevia ~10 MB/s
  (compactação do RocksDB, ~1 GB de estado local, e checkpoints incrementais dos 7 jobs a cada
  30 s).
- Correção: disco trocado para Premium_LRS de 256 GB (P15, 1.100 IOPS), e
  `infra/validacao_vm.sh` passou a criar a VM assim. É um limite da VM, não do pipeline: na
  máquina de desenvolvimento (SSD local) os testes da carteira rodaram sem esse atraso.

## Rodada 3: `posicao` não acompanha o ritmo ao vivo (`rodada-3/`)

- Roteiro completo, de 20:28 de 15/12 até 01:59 de 16/12, sem falta de memória.
- Passou: memória (pico de 5.248 MiB, teto de 8.192), DLQ com injeção e reprocessamento, arquivo
  da sessão 1, reconciliação da sessão 2, segredos, CPF e `mvn verify`.
- Falhou: latência ponta a ponta (p95 de 1.596 s, meta de 10 s), alertas da sessão e a
  reconciliação do fim da sessão 1 (o atraso não zerou em 6 tentativas).
- Causa: cada fechamento gera um tique por contrato ativo, de 30 a 40 mil, e o `estado do
  contrato`, com paralelismo 1, levava de 80 a 117 s por fechamento (p50 de 79 s). Chega um
  fechamento por minuto, então o atraso da `posicao` cresceu até 183 mil mensagens.
- Correção: `estado do contrato` e as saídas dele com paralelismo 3; TaskManager com 12 slots.

## Rodada 4: o gargalo passa ao `carteira` (`rodada-4/`)

- A primeira tentativa rodou com a imagem antiga do Flink: o roteiro da VM não reconstruía a
  imagem (`make up` não inclui o perfil `streaming`). Ele passou a rodar `make flink-build` antes
  de cada sessão.
- Com a imagem nova, a reconciliação inicial deu diferença 0 com paralelismo 3, e a `posicao`
  zerou o atraso do retrato em ~14 min.
- Ao vivo, o `carteira` passou de 69 mil para 122 mil mensagens de atraso em 2 min. Estavam
  100% ocupados a janela OVER de 24 h das propostas (`OverAggregate`) e o JOIN final de
  `serving_cliente_features`, com a cadeia da `posicao` sob contrapressão e carga média de ~4,1
  em 4 vCPUs.
- Correção: a `posicao` só publica em `interno.posicao_contrato` quando muda um campo que o
  `carteira` agrega. `serving.posicao_contrato` continua atualizado a cada fechamento.

## Rodada 5: RocksDB da `posicao` parando as escritas (`rodada-5/`)

- `pytest`: 596 passaram e 1 falhou
  (`test_contrato_que_cruza_31_dias_gera_transicao_no_topico_e_no_serving`, sem transição em
  180 s). O erro do DQ-06 é o mesmo da limpeza do fim, já conhecido.
- Reconciliação inicial com diferença 0. Ao vivo, o `carteira` ficou entre 3 mil e 16 mil
  mensagens de atraso e a `posicao` em dente de serra: ~16 mil depois de cada checkpoint.
- Os checkpoints da `posicao` passaram a levar 443 s, 669 s e mais de 621 s. As 3 subtarefas
  do `estado do contrato` estavam disparando temporizadores (0 registros de entrada por segundo,
  100% ocupadas), com o RocksDB parando as escritas à espera de flush: mais de mil avisos
  `Stopping writes` por subtarefa (`logs/rocksdb-stalls.log`).
- Correção: estado da `posicao` na heap, sem offset para os tiques, a última faixa só regravada
  quando muda, e a memória gerenciada em 30%.

## Rodada 6: estado da `posicao` na heap (`rodada-6/`)

- `pytest`: 596 passaram e 1 falhou (`test_reconciliacao_continua_zero`). Desta vez a falha
  mostrou a diferença: o `serving` tinha mais contratos ativos que o `oltp` (cartão: 369 contra
  309).
- Com o estado na heap, os checkpoints da `posicao` ficaram rápidos (21 em 10 min), mas o estado
  ocupou 123 MB serializados. Na reconciliação inicial, o `arquivamento` e o `espelho` caíram por
  `Java heap space` (4 vezes), e a rodada foi interrompida.
- O `make down` não rodou na parada, e o slot de replicação foi removido da máquina de
  desenvolvimento (`connect.operar slot --remover`).
- Correção: estado de volta ao RocksDB, memória gerenciada de volta a 40%, e o tique sem
  escrita de estado (ADR 012, decisão 13).

## Rodada 7: tique sem escrita de estado (`rodada-7/`)

- `ruff` ok; `mvn verify` ok (126 testes, entre eles `tiqueRepetidoDeFechamentoAntigoNaoVoltaODia`).
- `pytest`: 597 passaram e nenhum falhou (41 min 49 s). A `test_reconciliacao_continua_zero`,
  que falhava nas rodadas 4 e 6, passou. O único erro é o conhecido no teardown de
  `test_dq06_reprocessado_reflete_no_serving_e_repetir_nao_duplica` (409: imagem do Connect em
  uso), sem relação com o teste. O log do `pytest` não foi guardado: uma segunda execução
  interrompida o sobrescreveu, ao editar o roteiro enquanto ele rodava.
- As sessões 1 e 2 (2 h ao vivo, injeção de falhas, arquivo) não rodaram, por decisão do
  operador. Ver `retomar-validacao.md`.

## Rodada 8: janela de 2 h completa, com latência e alertas reprovados (`rodada-8/`)

Só a `sessao1`, em 18/12/2026, das 00:45 às 03:30 UTC. O ajuste do RocksDB (ADR 012, decisão 14)
está só no código local: esta rodada não o usou.

- Passou: 7 jobs em RUNNING com `pendentes` 0 no fim; memória (pico de 4.748 MiB, teto de 8.192);
  injeção na DLQ (DQ-01 a DQ-06 ok, `DOMINIO` pulado); reconciliação inicial com diferença 0, na
  terceira tentativa.
- Latência reprovada: p95 de 17,8 s (p50 de 9,0 s), para a meta de 10 s. Na rodada 3 era 1.596 s.
- Alertas de rajada reprovados: das 34 rajadas da sessão (20/11/2026 a 24/03/2027), 5 geraram
  alerta. Não houve alerta falso.
- O `alertas-sessao.json` mostra 119 rajadas em 448 dias porque o banco guarda os dias ao vivo de
  rodadas anteriores. Para conferir uma sessão só, usar `--desde` e `--ate`.
- Concentração não avaliada: o período injetado (30/01 a 13/02/2026) é de uma rodada anterior, e
  não se repete num banco que já passou dele.
- Causa parcial das rajadas perdidas (ADR 012, decisão 15): em `valido.core.proposta`, 705 de 9.561 propostas ao vivo
  (7,4%) chegam mais de 1 min simulado atrasadas dentro da partição, e 242 mais de 10 min (máximo
  de 419,6 min). O watermark do `velocity` tolera 1 min. No `oltp` a ordem está correta, então a
  desordem surge no `validador`, no operador `DiaSimulado`. Ela não explica toda a perda.
- A investigar: o `oltp` tem 9.590 propostas no período, e o tópico validado tem 9.561 inserções.
- Não rodaram: reconciliação do fim da sessão, arquivo, `sessao2`, segurança e `testes`.

## Rodada 9: roteiro completo, fase aprovada com a meta de latência revista (`rodada-9/`)

Em 24/12/2026, com o ambiente e a VM recriados do zero e as decisões 14 a 17 no código. As
evidências estão em `README.md` e nos arquivos de cada critério (`transicoes.md`, `dlq.md`, `alertas.md` e `arquivo.md`).

- Passou: `test_streaming_velocity.py` com 21 de 21, depois da decisão 18 (a 1ª execução deu 20
  de 21); sessão 1 com reconciliação inicial na 1ª tentativa, 33 de 33 rajadas, 0 falso, a
  concentração só para BA/pessoal, injeção na DLQ (DQ-01 a DQ-06), memória (pico de 4.436 MiB) e
  atraso de consumo (`pendentes` até 4); fim da sessão 1, arquivo e sessão 2 com diferença zero;
  segurança.
- Latência p95 de 14,4 s: reprovada na meta de 10 s e aprovada depois que o responsável reviu a meta
  para 15 s (ADR 012, decisão 20).
- Corrigido durante a rodada: as rajadas do simulador em 9 min e o isolamento do teste de
  velocity na suíte completa (decisão 18); o erro 409 no teardown, de duas pilhas de captura com a
  mesma imagem (decisão 18; a imagem de teste do Connect deixou de ser apagada no fim); a medida do atraso que não zerava com os marcadores de transação, e
  derrubou a 1ª reconciliação do fim da sessão 1 (decisão 19); o `make segredos`, que acusava o
  `.env` e a chave da VM, ignorados pelo Git (`README.md`, seção Segurança); e o aviso falso de
  segredo no `infra-up` com o Docker parado.
