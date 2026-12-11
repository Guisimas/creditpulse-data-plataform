-- Schema do core de crédito e validação de CPF usada pela constraint ck_cliente_cpf_valido.

CREATE SCHEMA IF NOT EXISTS core;

-- 11 dígitos, sem sequência repetida (000…, 111…) e com os dois dígitos verificadores corretos.
CREATE OR REPLACE FUNCTION core.cpf_valido(cpf CHAR(11))
RETURNS BOOLEAN
LANGUAGE plpgsql
IMMUTABLE
PARALLEL SAFE
AS $$
DECLARE
    soma INTEGER;
    dv1  INTEGER;
    dv2  INTEGER;
BEGIN
    IF cpf IS NULL OR cpf !~ '^[0-9]{11}$' OR cpf ~ '^(\d)\1{10}$' THEN
        RETURN FALSE;
    END IF;

    soma := 0;
    FOR i IN 1..9 LOOP
        soma := soma + substr(cpf, i, 1)::INTEGER * (11 - i);
    END LOOP;
    dv1 := (soma * 10) % 11;
    IF dv1 = 10 THEN
        dv1 := 0;
    END IF;

    soma := 0;
    FOR i IN 1..10 LOOP
        soma := soma + substr(cpf, i, 1)::INTEGER * (12 - i);
    END LOOP;
    dv2 := (soma * 10) % 11;
    IF dv2 = 10 THEN
        dv2 := 0;
    END IF;

    RETURN dv1 = substr(cpf, 10, 1)::INTEGER AND dv2 = substr(cpf, 11, 1)::INTEGER;
END;
$$;
