-- Exceção de privilégio: usada só se o Debezium falhar com replicação e leitura.
-- O erro original e a permissão vão para o registro da V3 (`make excecao-privilegio`).
GRANT azure_pg_admin TO debezium_spike;
