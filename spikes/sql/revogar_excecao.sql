-- Revoga a exceção de privilégio antes da remoção da infraestrutura (`make limpar-credenciais`).
REVOKE azure_pg_admin FROM debezium_spike;
