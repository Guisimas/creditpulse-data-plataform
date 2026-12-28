-- A trava que impede CPF em claro confundia parte dos aparelhos com um CPF: o identificador deles é
-- um UUID, e 1 em cada ~130 tem 11 dígitos seguidos. O banco recusava o alerta, e o job `espelho`
-- ficava reiniciando sem gravar mais nada.
-- A regra continua valendo para todo o resto do texto; só os UUIDs completos saem da conferência.
ALTER TABLE serving.alerta DROP CONSTRAINT ck_alerta_entidade_sem_cpf;
ALTER TABLE serving.alerta
    ADD CONSTRAINT ck_alerta_entidade_sem_cpf CHECK (
        regexp_replace(
            entidade_id,
            '\m[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\M', '', 'g'
        ) !~ '[0-9]{11}'
    );
