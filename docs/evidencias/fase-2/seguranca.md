# Segredos (SC-009)

Verificado em 2026-12-13, ao fim da sessão de validação:

- `gitleaks` (v8.28.0, `.gitleaks.toml` do projeto) no repositório inteiro: **no leaks found**.
- `GET /connectors/creditpulse-cdc/config` no Kafka Connect devolve
  `database.password = ${env:PG_DEBEZIUM_SENHA}` e `database.hostname = ${env:PG_HOST}`: a senha
  nunca passa pela API REST nem é gravada em `_connect_configs` (research C1).
- A senha do papel `debezium` não aparece em nenhum log da sessão: logs dos contêineres `connect`
  e `monitor-slot`, do `cdc-up`, da carga histórica, do simulador, da sonda e dos testes
  (busca literal pelo valor, 0 ocorrências).
- O teste `test_senha_errada_falha_sem_vazar_segredo` confirma que a mensagem de falha de
  autenticação não traz a senha.
