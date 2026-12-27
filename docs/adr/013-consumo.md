# ADR 013 — Consumo: API, Power BI e alertas (fase 4)

- **Status**: aceito. API, alertas, PD vazio e Power BI foram validados na nuvem
  (`docs/evidencias/fase-4/`).
- **Data**: 2026-12-25

## Contexto

A fase 4 põe o pipeline em uso: uma API de risco (`/v1`) para os sistemas internos, um relatório
do Power BI em DirectQuery sobre o `serving` e o envio dos alertas da fase 3 a um canal da equipe.
Os alertas saem do tópico `credito.alerta.v1`, passam pelo `alert-relay` (contêiner na stack),
pelo tópico do Event Grid e pela Azure Function `enviar_alerta`, que envia ao canal e marca o
envio em `serving.alerta`. As decisões abaixo não decorrem diretamente dos requisitos, e as
próximas fases precisam conhecê-las para não desfazê-las por engano.

## Decisões

### 1. Discord no lugar do Teams

O canal da equipe era o Teams. A conta disponível é de Teams pessoal, que não oferece webhook de
entrada nem fluxos. Os alertas vão a um canal do Discord por webhook, com o mesmo desenho (relay →
Event Grid → Function → webhook) e os mesmos critérios: entrega em até 30 s e nenhuma mensagem
duplicada.

O formato da mensagem fica isolado em `functions/alertas/mensagem.py` (um *embed* por alerta, cor
por severidade, CPF sempre mascarado, dispositivo abreviado). Voltar ao Teams é trocar esse módulo
e a URL, sem mexer no relay, no Event Grid nem no ciclo de envio.

Alternativas descartadas: uma assinatura de teste do Microsoft 365 (expira e pode virar
cobrança); e-mail (não dá para medir bem os 30 s).

### 2. Caminho relay → Event Grid → Function

O relay consome o tópico de alertas sem confirmação automática e publica cada item como
CloudEvent 1.0 (`br.creditpulse.alerta.v1`, `id` = `alerta_id`). Ele só confirma o offset depois
que o Event Grid aceita o evento: até a Function, a entrega é "pelo menos uma vez", e a Function
torna o efeito "no máximo uma vez" (decisão 4). A assinatura entrega um evento por invocação.

O relay publica com um service principal próprio (`sp-creditpulse-relay-*`), que tem só o papel
`EventGrid Data Sender` no tópico. O tópico continua sem chave de acesso, como desde a fase 1. O
módulo `identidade_flink` virou o genérico `identidade_servico`, usado pelo Flink e pelo relay;
um bloco `moved` mantém os recursos do Flink.

A assinatura com destino em Function só pode ser criada depois que o código existe. Por isso a
publicação tem duas etapas no mesmo alvo: `make funcao-publicar` empacota a Function com as
dependências para Linux, publica o zip, espera as duas funções aparecerem e só então aplica o
Terraform com a assinatura (`assinatura_alertas = true`). O `make infra-up` sozinho sobe o
ambiente sem assinatura.

Alternativas descartadas: o relay mandar direto ao canal (tira o Event Grid e a Function do
desenho); uma fila do storage entre o Event Grid e a Function (a Function deixaria de ser disparada
pelo Event Grid, e o gatilho de fila faz sondagem); criar a assinatura pelo `az`, fora do
Terraform.

### 3. Resumo de fechamento montado no relay

Os alertas de rajada (`VELOCITY_CHECK`) e de concentração (`CONCENTRACAO`) saem um a um. Os de
faixa de atraso (`FAIXA_ATRASO`, contratos que passaram de 90 dias) saem num resumo por dia
simulado, para não afogar os urgentes. O relay guarda esses alertas por `data_referencia` e fecha
o resumo no primeiro destes eventos: chega um alerta de um dia posterior, passam 6 s sem alerta
novo daquele dia, ou o resumo chega a 500 alertas (`alert_relay/config.toml`).

O evento de resumo (`br.creditpulse.alerta.resumo.v1`) leva só a data e os `alerta_id`s; o `id` é
um UUID v5 da data e dos ids ordenados, e a releitura gera o mesmo evento. O offset confirmado
nunca passa do alerta mais antigo ainda no buffer, então um reinício relê e remonta o buffer. Um
fechamento que se espalha por mais de 6 s vira resumo e complemento, sem perder nem repetir
contrato.

O relay é o único ponto que vê o fluxo inteiro e em ordem. A Function não guarda estado e pode
rodar em várias instâncias ao mesmo tempo. Esperar o próximo fechamento de dia (60 s reais)
estouraria os 30 s.

### 4. No máximo uma mensagem: reserva antes do envio e envio incerto

O webhook do Discord não aceita chave de idempotência. Entre talvez duplicar e talvez não enviar,
vale o critério de nenhuma duplicata. A Function reserva o alerta numa transação curta antes do
pedido (`pendente` → `enviando`) e só envia se a reserva pegou a linha:

- reserva sem linha, com o alerta em outro status: é reentrega ou releitura; registra
  `duplicata_ignorada` e termina com sucesso;
- alerta que ainda não está no banco (o `espelho` lê o mesmo tópico em paralelo): espera até 20 s
  e falha a invocação, para o Event Grid entregar de novo mais tarde;
- erro comprovado do canal (4xx que não 429, ou 5xx depois das tentativas): `falhou` com o motivo;
- tempo esgotado ou conexão caída depois do envio do pedido: não se sabe se a mensagem saiu; vira
  `falhou` com `motivo = 'envio_incerto'`.

O reenvio por comando (`make alertas-reenviar`) só pega um envio incerto com `INCLUIR_INCERTOS=1`,
decisão do operador depois de olhar o canal. Um timer (`varrer_envios`, a cada minuto) passa a
`falhou`/`envio_incerto` o que ficou `enviando` por mais de 2 min (a Function morreu no meio) e a
`falhou`/`nao_entregue` o que ficou `pendente` por mais de 12 min (o Event Grid desistiu depois de
10 tentativas em 10 min). O timer também mantém uma instância aquecida, o que reduz a partida a
frio sem pagar instância sempre pronta.

O resumo usa a tabela `serving.resumo_envio`. Numa transação com trava consultiva pela data, a
Function filtra os alertas do evento que ainda estão pendentes, cria o resumo (complemento =
quantidade de resumos já existentes da data), reserva os alertas com o `resumo_id` e só então
envia.

`serving.alerta` passa a ter dois escritores, separados por coluna: o `espelho` insere o conteúdo,
e o papel `alerta_envio` só pode atualizar as colunas de envio (`GRANT UPDATE` por coluna). Assim a
API e o Power BI leem o alerta e o envio numa linha só.

Alternativas descartadas: enviar e marcar depois (duplica quando a Function morre entre os dois
passos); guardar a idempotência no storage da Function; apagar e reenviar a mensagem pelo id (a
equipe já viu a primeira).

### 5. Acesso da Function ao banco: regra "serviços do Azure"

A Function Flex Consumption não tem IP de saída fixo. O Postgres ganha a regra de firewall que
libera os serviços do próprio Azure (`AllowAllAzureServicesAndResourcesWithinAzureIps`), criada
pelo Terraform (`liberar_servicos_azure`) e destruída com o ambiente. Para compensar:

- TLS `verify-full`, com os certificados raiz do Azure empacotados na Function;
- um papel exclusivo, `alerta_envio`, que só lê os alertas e grava o status de envio;
- a senha do papel gerada pelo Terraform e guardada no cofre.

**Risco aceito**: a regra libera o banco para qualquer recurso hospedado no Azure, inclusive de
outros clientes, que ainda precisariam de usuário e senha válidos. O risco vale enquanto o
ambiente existe só durante a validação. Endpoint privado e rede virtual são pagos. Liberar a lista
publicada de IPs do serviço é frágil, porque ela muda.

### 6. Segredos da Function em configuração da aplicação

O cofre é a fonte de todo segredo (`pg-alerta-envio-senha`, `discord-webhook-alertas`). A Function
recebe os valores como configuração criptografada da própria aplicação, escrita pelo Terraform,
e não como referência ao cofre. A referência do App Service ao Key Vault não passa pelo firewall
do cofre, que só aceita o IP da máquina de operação; abrir o cofre à internet ou ligar uma rede
virtual pioraria a postura ou custaria.

A URL do webhook é tratada como segredo em todo lugar. Os logs a trocam por `<webhook>`, e os
loggers `httpx` e `httpcore` ficam em `WARNING`, porque no `INFO` registram a URL completa. Um
`CHECK` impede que o motivo gravado no banco contenha uma URL.

### 7. API: chave de acesso por hash e leitura por visão

A API (`api/`, FastAPI com pool assíncrono, papel `api_reader`) exige `X-API-Key` nos endpoints de
dados. A configuração guarda só o SHA-256 das chaves (`API_CHAVES_SHA256`); a comparação é em
tempo constante, contra todos os hashes. A chave de demonstração fica no cofre (`api-chave-demo`).
Sem chave, ou com chave errada, a resposta é 401 sem dado. Cada 401 é contado nas métricas, e a
chave recebida nunca vai para o log.

Os alertas são lidos da visão `serving.alerta_consumo`, nunca da tabela: o CPF já vem mascarado da
fase 3, e a visão abrevia o identificador de dispositivo. A API e o Power BI usam a mesma visão.

A API e o relay publicam portas só em `127.0.0.1` (VM ou máquina de desenvolvimento). Limitar a
taxa de chamadas fica fora desta fase. O OpenAPI é versionado em `contracts/api/openapi.json`, e
o CI falha quando ele diverge do gerado pela aplicação.

### 8. PD do dia em tabela vazia

`serving.pd_contrato` é criada nesta fase, vazia, com a chave `(contrato_id, data_referencia)`. A
API devolve a nota com a maior data de referência de cada contrato, ou `pd: null`. O modelo de PD
de uma fase posterior grava a tabela sem mudar o contrato da API nem o relatório.

### 9. Meta de entrega no envio, não na ponta a ponta

A meta era o alerta no canal em até 30 s depois do commit que o disparou. Na validação de
26/12/2026 (1 h ao vivo, 338 alertas, 3 reinícios do relay e 7 reentregas forçadas, mais 10 em 27/12), nenhuma
mensagem foi duplicada nem perdida, mas a ponta a ponta passou dos 30 s. A medição separou onde
está o tempo:

| Tipo | Commit → alerta no `serving` | Alerta no `serving` → canal | Ponta a ponta (p95) |
|---|---|---|---|
| `VELOCITY_CHECK` (16) | 11 a 47 s | p95 4,4 s | 47,9 s |
| `CONCENTRACAO` (1) | 239 s (o job só emite no fechamento da janela) | 1,0 s | 239,7 s |
| `FAIXA_ATRASO` (68 resumos) | 14 a 23 s; até 420 s nos 10 primeiros minutos, com o processamento ainda alcançando a carga histórica | p95 8,5 s (inclui os 6 s de espera do resumo) | 419,3 s |

O caminho construído nesta fase (relay, Event Grid, Function e canal) leva cerca de 1 s por
alerta e de 7 a 8 s por resumo. O resto é o processamento em streaming da fase 3, cuja latência
já foi aceita como limite da arquitetura (ADR 012, decisão 20).

**Decisão do responsável (26/12/2026):** a meta de 30 s passa a valer do alerta gravado no
`serving` (`gravado_em`; para um resumo, o maior dos alertas dele) até a mensagem no canal
(`enviado_em`). A ponta a ponta continua medida e registrada em cada execução de
`make alertas-entrega` (`ponta_a_ponta` por tipo e `ponta_a_ponta_acima_de_30_s`), sem reprovar.
Duplicidade, alertas não entregues e o invariante dos resumos continuam reprovando. A primeira
medição, com o critério antigo, fica nas evidências com `ok: false`.

**Alternativas não adotadas agora:** encurtar as janelas e as esperas dos jobs de alerta, mais
vCPU na VM e uma espera de aquecimento antes da sessão. Ficam para uma fase futura, se a meta
ponta a ponta voltar a ser exigida.

## Consequências

- **Limitação conhecida, para uma fase futura:** com o simulador parado, o job `posicao` não propaga
  um pagamento isolado para o `serving` (esperou ~15 min na observação de 26/12). A causa provável,
  ainda não reproduzida, é a conexão JDBC ociosa derrubada em silêncio. O job não foi alterado nesta
  fase; a observação e os próximos passos estão em
  `docs/evidencias/fase-4/posicao-simulador-parado.md`.
- Uma mensagem nunca é enviada duas vezes pelo caminho automático. Em troca, um envio incerto
  fica parado até o operador decidir, e o README explica o que fazer com alertas `falhou`.
- A regra "serviços do Azure" e os segredos em configuração da aplicação são riscos aceitos desta
  fase. Uma fase com rede privada deve rever as duas decisões juntas.
- Com os perfis `streaming` e `consumo` juntos, os limites de memória da stack somam cerca de
  8,3 GiB. A validação completa roda na VM de validação, e a máquina local usa o perfil `consumo`
  sem o `streaming`.
