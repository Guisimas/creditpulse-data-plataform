# ADR 014 — Operação de produção (fase 5)

- **Status**: aceito e implementado. Validado na nuvem em 28 e 29/12/2026
  ([evidências](../evidencias/fase-5/README.md)). O disparo da carga diária atrasada fica para a fase 6.
- **Data**: 2026-12-27

## Contexto

As fases 1 a 4 entregaram o pipeline completo, da captura ao canal de alertas. A fase 5 o prepara
para ser operado: um painel de saúde, alertas operacionais, testes de caos, reprocessamento (replay),
runbook e o CI completo. Antes disso, ela resolve três pendências da fase 4: o pagamento isolado que
demora a chegar ao `serving`, o Metaspace que se esgota ao recarregar os jobs e a máscara do CPF no
Discord. As decisões abaixo não decorrem diretamente dos requisitos.

## Decisões

### 1. Alerta de DLQ sobre uma janela de 5 minutos

O alerta dispara quando mais de 0,5% dos eventos lidos pelo validador nos últimos 5 minutos foram
reprovados. Sem eventos na janela, o estado é normal. O percentual desde o início da sessão
esconderia um problema novo atrás de horas de tráfego bom, e uma janela mais curta dispararia com
poucos eventos ruins. O limite de 0,5% não muda.

### 2. Alertas operacionais só no Grafana

Os alertas desta fase falam do pipeline, não do crédito. Eles aparecem no Grafana e não vão a nenhum
canal externo. O canal do Discord continua só com os alertas de risco, e o caminho de envio da fase 4
(ADR 013) não muda. Quem opera precisa olhar o Grafana: nesta fase, ninguém é avisado fora dele.

### 3. Três alertas complementares

Além dos quatro exigidos (lag alto, conector parado, DLQ alta e carga diária atrasada), há três:
slot de replicação crescendo, job do Flink fora do ar e checkpoint atrasado. São
falhas que os quatro não mostram a tempo. Um slot que cresce, por exemplo, enche o disco do
Postgres sem gerar atraso no Kafka. Eles não contam para o critério de aceite.

O alerta de carga diária atrasada é criado agora e testado na fase 6, quando a carga existir.

### 4. Serviço `monitor-saude`

Alguns indicadores do painel não existem no Prometheus: latência ponta a ponta, latência da captura,
atualidade de cada tabela, resultado da última reconciliação e estado do conector. Um serviço novo os
publica na porta 9407, só em `127.0.0.1`.

Ele não foi juntado ao `monitor-slot`, que já existe, porque os dois precisam de credenciais
diferentes. O `monitor-slot` tem só a senha do papel `debezium`. O `monitor-saude` lê também o
`serving` e grava a sonda da captura, com os papéis `api_reader` e `simulador`. Juntos, um serviço
simples passaria a carregar três senhas, e uma falha num indicador derrubaria a vigilância do slot,
que protege o disco do banco.

O perfil `observabilidade` passa a pedir até 512 MiB a mais de memória. A validação completa roda na
VM de validação, onde esse valor cabe.

Alternativas descartadas: um exportador genérico de SQL (peça nova, e não faz o pareamento entre a
origem e o `serving`); medir dentro do Flink (não enxerga o commit no `serving`).

### 5. Replay a partir dos eventos já validados

O replay relê os tópicos `valido.*` nos cinco jobs que gravam o `serving` (`posicao`, `carteira`,
`velocity`, `concentracao` e `espelho`). Ele aceita qualquer offset ou data da sessão atual. O estado
inicial é o ponto guardado mais recente que não passe do pedido: savepoints dos cinco jobs e, tirada
**depois** deles, uma cópia das tabelas. Nessa ordem a cópia pode estar à frente do estado, e o
reprocessamento a sobrescreve; na ordem contrária, eventos se perderiam.

O `validador` e o `arquivamento` ficam fora: reler os eventos brutos gravaria de novo os tópicos
validados e o arquivo do ADLS.

O resultado é conferido linha a linha (`flink/comparar.py`). Só ficam fora da comparação os horários
de gravação e as colunas de envio dos alertas:

| Tabela | Fora da comparação |
|---|---|
| `posicao_contrato`, `posicao_carteira`, `cliente_features` | `atualizado_em` |
| `transicao_faixa` | `processado_em`, `gravado_em` |
| `alerta` | `gravado_em` e as colunas de envio (`status_envio`, `enviado_em`, `mensagem_id`, `resumo_id`, `reservado_em`, `tentativas`, `motivo`) |

Excluir outra coluna exige registro aqui. Uma divergência se resolve na causa, não na lista.

### 6. Dez minutos para se recuperar da queda do Postgres

No teste em que o Postgres é reiniciado, o pipeline tem 10 minutos para voltar ao normal, contados da
primeira conexão que o banco aceita, sem ação humana. Reinícios automáticos de um job ou da tarefa do
conector são aceitos e ficam registrados. O requisito pede recuperação sozinha, mas não dá prazo; sem
um prazo, qualquer demora passaria.

### 7. O CI lê o estado real do Terraform, só para leitura

O CI passa a rodar `terraform plan` contra o estado verdadeiro. A autenticação usa OIDC: o GitHub
troca um token de curta duração com o Azure, sem senha guardada. A identidade só lê o arquivo de
estado do ambiente e não tem nenhum papel na assinatura. O plano roda sem atualizar o estado a partir
da nuvem (`-refresh=false`) e sem trava, então não abre o firewall do cofre nem grava nada.

**Risco aceito pelo responsável (27/12/2026):** o arquivo de estado contém as senhas do ambiente. Quem
puder enviar código a uma branch deste repositório pode alterar o CI e lê-las. O risco é aceito
porque só o responsável tem essa permissão e o ambiente só existe durante as validações. As proteções
são: o job não roda em pull request de fork, só ele pode pedir o token, e a saída mostra apenas o
endereço de cada recurso e a ação, nunca valores.

Dar permissão de envio a outra pessoa exige rever esta decisão antes.

Como ficou:

- A leitura vale só para o arquivo de estado do ambiente, na versão atual. O estado do bootstrap e as
  versões antigas são recusados, e o CI confere isso: só a resposta 403 conta como recusa.
- A credencial aceita o identificador do repositório com os números do dono e do projeto. Um repositório
  recriado com o mesmo nome não ganha acesso.
- IP, e-mail, webhook e operador saem do próprio estado, sem aparecer no log. Sem ambiente criado, são
  fictícios. O operador virou variável do Terraform, para a identidade do CI não aparecer como troca de
  papéis.
- Um erro do Terraform mostra só o arquivo e a linha, porque a mensagem pode trazer um valor.

Alternativa descartada: planejar contra um estado vazio. Não exige acesso, mas só mostra que tudo
seria criado, e não o que a mudança altera.

### 8. Suíte do Python dividida em dois jobs

Todo teste que sobe contêiner recebe o marcador `integracao`, aplicado pelo `conftest.py` da raiz a
partir das fixtures que ele usa. O CI roda `unitarios` e `integracao` em paralelo, e um teste confere
que cada teste cai em exatamente um dos dois. Os testes em Java ganham um job próprio.

### 9. Desligamento automático da VM de validação

Em 27/12/2026 a VM ficou quase 9 h ligada sem uso depois da suíte. A criação dela passa a programar o
desligamento para até 12 h depois. Se a programação falhar, o comando avisa que a VM está ligada e
termina em erro. O desligamento para só a cobrança da VM; disco, IP e Postgres continuam cobrados
até a remoção, que segue obrigatória.

### 10. Ociosidade de 10 s no `validador` e no `posicao`

Sem eventos novos, cada um dos dois jobs segura o último evento pelo tempo de ociosidade antes de
liberá-lo, para manter a ordem (ADR 012, decisão 10). Com 30 s em cada um, um pagamento isolado
esperava 60 s só nisso, e o limite aceito é de 60 s até o `serving`. Por decisão do responsável
(28/12/2026), a ociosidade cai para 10 s e o limite não muda: a espera vira 20 s, e sobram 40 s para o
checkpoint que libera a transição (até 30 s) e a gravação.

**Custo**: um evento que chegue depois de mais de 10 s de silêncio pode encontrar o watermark à frente
dele. Ele continua sendo processado, mas deixa de ser esperado na ordem. A captura leva cerca de 1 s,
bem abaixo disso. Com tráfego contínuo nada muda. Os jobs SQL seguem com 30 s.

Alternativa descartada: manter 30 s e subir o limite para 2 minutos.

### 11. Conexão com limite de espera e driver do Postgres fora do jar

As duas causas foram confirmadas na nuvem (`docs/evidencias/fase-5/pagamento-isolado.md` e
`metaspace.md`).

- **Conexão**: a rede corta conexões ociosas sem avisar, e o TCP levava ~16 min para desistir, mais que
  os 10 min da transação do Kafka. Os jobs passam a usar keepalive (60 s, pelo `sysctls` do compose) e
  30 s de limite por comando. Trocar só o limite do sistema (`tcp_retries2`) deixaria a conexão morrer
  e atrasaria todo pagamento isolado; alongar a transação só esconderia a perda.
- **Driver**: dentro do jar, cada job registrava o seu driver no `DriverManager` da JVM, que prendia as
  classes do job depois de encerrado. O driver passa para `/opt/flink/lib`, um só para todos. Subir o
  teto do Metaspace foi descartado, porque só adiaria a queda.
- **Thread de limpeza do driver** (01/01/2027): ela vive 30 s sem conexões e segura as classes do job que a
  criou. Conforme a recarga demorasse mais ou menos que isso, sobravam 7 ou 8 carregadores de classes, e o
  teste da recarga reprovava ao comparar os dois patamares (+11,9%), sem acúmulo. O prazo passa a 1 s, e a
  thread termina entre parar e religar os jobs. O critério de 5% não mudou. A opção vai na imagem, por
  `FLINK_ENV_JAVA_OPTS_TM`: no `FLINK_PROPERTIES`, duas opções chegam à JVM coladas numa só.
- **Medição da recarga**: o Flink guarda por 5 minutos as classes geradas dos jobs SQL. Recarregar a
  cada minuto empilhava gerações ainda válidas e parecia vazamento. Cada carga passa a ficar mais de 5
  minutos no ar antes da seguinte. O limite de 5% não mudou.

### 12. Leitura na ordem do banco quando há acúmulo

Ao vivo, os tópicos andam juntos, e o maior `commit_em` já lido serve de relógio para todos. Com
acúmulo (a volta de uma queda, um replay), não: o calendário, pequeno, é lido inteiro num instante,
enquanto as parcelas ainda estão no começo. O relógio saltava para o fim, e o que faltava ler era
aplicado fora de ordem, o que podia criar transições que nunca existiram ou deixar a posição num dia
anterior.

- **Relógio da partição mais atrasada.** Na subida, a `posicao` e o `concentracao` consultam o fim de
  cada partição. Até todas chegarem lá, o watermark é o da mais atrasada (`LeituraOrdenada`). Depois,
  volta a regra de sempre: a latência ao vivo não muda.
- **Um fechamento de cada vez.** O estado do contrato aplicava tudo o que o watermark tinha liberado
  antes de recalcular o fechamento. Num salto de vários dias, só o último contava. Agora cada disparo
  aplica só o que vai até o seu instante.
- **Tiques na ordem do banco.** O fechamento espera os contratos gravados antes dele (`EmOrdem`), sem
  atraso a mais, porque a posição já esperava o mesmo watermark.
- **Atrasado não é repetido.** Com o fluxo parado, o watermark segue o relógio e os fechamentos chegam
  à `posicao` já atrasados. O contrato os descartava como se fossem repetição, e a transição saía no
  último dia da sequência; relida, saía no dia certo, e sobravam as duas. Agora quem descarta a
  repetição é o operador dos tiques, que guarda o último fechamento processado.
- **O tique espera a referência.** O tique e a referência do fechamento chegam à `posicao` por caminhos
  diferentes, e o da referência lê a provisão no banco. Num fechamento atrasado, o watermark já não
  segura o tique: se ele passava na frente, o dia se perdia e a transição saía com a data do fechamento
  seguinte. Relida, saía no dia certo, e sobravam as duas. Apareceu uma vez no CI, em 30/12/2026, no teste
  que relê tudo. Agora o tique fica guardado até a referência chegar.
- **Atrasado não é repetição.** A `posicao` descartava o evento com offset menor que o último aplicado da
  mesma partição. As parcelas de um contrato novo podem chegar em dois pedaços, com o segundo de offset
  menor: a parcela se perdia, e o `comprometimento_renda` do cliente saía menor até ela mudar de status.
  Apareceu uma vez no CI, em 01/01/2027, no teste que compara o replay. A repetição agora é reconhecida
  só pelo `lsn` guardado em cada linha, e a parcela apagada deixa uma marca com o `lsn` dela.
- **Originação do `concentracao`.** Contratos e clientes deixam de ser duas tabelas unidas por um join
  comum, que entregava os contratos fora de ordem e fazia a janela descartá-los. É o risco que o ADR
  012 (decisão 12) deixou para esta fase.

- **Evento atrasado não volta a posição.** As linhas de uma transação podem chegar em dois pedaços. O
  atrasado entra no estado, mas a posição continua com o dia e o maior `lsn` da transação mais nova.
- **`qtd_propostas_24h` sem janela.** No `carteira`, a contagem usava uma janela de tempo de evento. Com
  o fluxo parado, as últimas propostas esperavam um watermark que não vinha. A contagem agora é uma
  agregação por cliente (`PropostasRecentesFn`), com o mesmo resultado em qualquer ordem, na hora.

O `velocity` não muda: o watermark dele já é calculado por partição, na fonte. Como toda janela, ele só
avalia as propostas da última hora simulada quando chegam outras mais novas.

### 13. Replay do `serving`

`make replay` refaz as cinco tabelas gravadas pelos jobs relendo `valido.*`, a partir de um estado
guardado por `make replay-ponto` ou do início da sessão.

- **Fora do replay:** o `validador` e o `arquivamento`, que duplicariam `valido.*` e o data lake; e
  `resumo_envio`, `parametro_provisao` e `pd_contrato`, que os jobs não gravam.
- **Savepoints antes da cópia.** A cópia à frente do estado é corrigida pelo reprocessamento; atrás
  dele, perderia eventos.
- **Nenhum alerta é reenviado.** O `alert-relay` fica parado, e as colunas de envio são guardadas em
  arquivo antes e repostas depois. Com algum envio em aberto, o comando recusa.
- **Sem desfazer.** Se parar no meio, o envio continua pausado, e o mesmo comando recomeça.
- **Limite conhecido:** os percentuais de provisão relidos são os atuais. Se a tabela mudar no meio da
  sessão, o replay aplica o valor novo também aos dias anteriores.

### 14. O sistema se recupera sozinho das quedas comuns

- **Jobs do Flink sem limite de tentativas.** Com 10 tentativas a cada 10 s, um banco fora do ar por
  menos de 2 minutos encerrava o job de vez. A espera agora cresce de 1 s a 60 s, sem limite. Um defeito
  permanente continua visível, porque o job fora do ar dispara alerta.
- **Tarefa do conector religada pelo `monitor-saude`.** O teste com o banco fora por 90 s
  (`connect/tests/test_captura.py`) deixou a tarefa em `FAILED`, e o Kafka Connect não a religa. O
  monitor faz isso, com espera de 10 s a 2 min. Ele nunca religa uma falha por schema incompatível, que
  exige uma pessoa.
- **Contêineres com `restart: unless-stopped`**, também para Redpanda, Kafka Connect e Flink. Limite: o
  jobmanager não tem alta disponibilidade, então, se ele cair, os jobs somem e a sessão recomeça.

### 15. Evento entregue duas vezes não muda resultado

Depois de uma queda, a captura e o `validador` podem gravar de novo o que já tinham gravado, com outro
offset.

- `velocity` e `carteira` contam propostas distintas, e não mensagens. Antes, uma rajada de 4 propostas
  repetidas viraria um alerta.
- `posicao` compara também o `lsn` da linha: uma versão igual ou mais antiga que a guardada é
  descartada. Só o offset não bastava, porque a repetição da captura vem com um novo.

Alternativa descartada: gravar `valido.*` em transação. Somaria até 30 s de espera pelo checkpoint e
estouraria a meta de latência.

### 16. Testes de caos

- **A janela aberta no caso 2.** Ao vivo, uma janela dura poucos segundos, menos que o intervalo entre
  checkpoints. O teste para a fonte, grava uma rajada e espera um checkpoint que a inclua: com o tempo dos
  eventos parado, a janela continua aberta. A referência sem falha é o replay dos mesmos eventos.
- **`kill -9` pelo processo do host.** O Docker trata `docker kill` como parada manual e não religa o
  contêiner.
- **Rajada do próprio teste no caso 3**, para haver um alerta novo dentro do prazo. Não é ação humana.
- **Um job com outro identificador reprova**, porque só aparece quando alguém o submete de novo.

### 17. Memtable de 8 MB no RocksDB

Na validação de 28/12, a `concentracao` ficou para trás depois da carga histórica: cada janela diária
levava ~10 s, com um checkpoint parado por mais de 10 minutos e a CPU ociosa. A leitura em ordem
(decisão 12) não criou o problema, só o expôs: antes, o job descartava as janelas antigas em vez de
calculá-las.

- **Causa.** O RocksDB reserva memória em blocos de 1/8 da memtable. Com a memtable padrão de 64 MB, cada
  bloco tem 8 MB, e a cota de um slot é de ~23 MB. Três estados em uso já passam dela, e cada gravação
  forçava uma descarga em disco. É o mesmo sintoma do ADR 012 (decisão 14), que aumentou a cota sem
  chegar à causa.
- **Ajuste.** `state.backend.rocksdb.writebuffer.size: 8mb` em todos os jobs. O bloco cai para 1 MB e a
  memória total não muda.
- **Resultado.** De 55.686 para 410 trocas de memtable, e o acúmulo inteiro lido em menos de 3 minutos
  ([medição](../evidencias/fase-5/rocksdb.md)).

### 18. O lag do painel e do alerta desconta o tráfego entre checkpoints

Com o pipeline em dia (p95 de 8,9 s), o alerta "Lag alto" disparou: o `carteira` oscilava até 2.200 e o
`arquivamento` ficava perto de 1.500. O Flink só confirma o offset no fim do checkpoint, então o atraso do
grupo inclui até 30 s de mensagens já processadas (ADR 012, decisão 14).

- **Medida.** O `monitor-saude` compara o offset confirmado com o fim que a partição tinha há 1 minuto,
  tempo de dois checkpoints. O limite não muda: 1.000 mensagens por 5 minutos.
- **O que continua aparecendo.** Um job parado ou travado some do desconto depois de 1 minuto, e o lag
  volta a crescer inteiro. O alerta passa a sair até 1 minuto mais tarde.
- **Alternativa descartada:** o `pendingRecords` do leitor. Na `concentracao` travada (decisão 17), ele
  marcava zero: tudo já tinha sido lido, e nada processado.

### 19. O identificador de um aparelho não é conferido como CPF

Durante o caos, o `espelho` passou a reiniciar sem parar: o banco recusava um alerta de velocity pela regra que
impede CPF em claro (nenhuma sequência de 11 dígitos em `entidade_id`). O valor era o UUID de um aparelho,
terminado em `736255608753`. Um em cada ~130 UUIDs tem 11 dígitos seguidos, e um só deles parava a gravação de
todos os alertas e transições seguintes.

- **Medida.** A migração `S004` tira os UUIDs completos do texto antes de procurar os 11 dígitos. A regra continua
  igual para todo o resto, inclusive para um CPF ao lado de um UUID.
- **Efeito.** O `espelho` voltou sozinho na tentativa seguinte e gravou os 453 eventos que esperavam, sem perda.
- **Por que não apareceu antes.** Depende do sorteio: nas fases 3 e 4, nenhum aparelho com alerta caiu nesse caso.

## Consequências

- O painel, os alertas e o monitor sobem pelo perfil `observabilidade`, separado do pipeline: sem ele,
  o pipeline funciona, mas ninguém o vigia.
- O replay só alcança a sessão atual. Os tópicos e os pontos guardados somem com o `make down`.
- O CI passa a depender do Azure num dos jobs. Uma falha externa o deixa vermelho, com uma mensagem
  que a distingue de um erro do código.
