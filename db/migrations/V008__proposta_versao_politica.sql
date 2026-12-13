-- Fase 2, migração controlada (US4; research C12): coluna opcional numa tabela capturada, aplicada
-- com a captura e o simulador ligados para provar que o contrato evolui sem parar o conector.
-- Aceita nulo e não tem default: o ADD COLUMN só muda metadados. O simulador grava com lista
-- explícita de colunas e não precisa mudar.

-- Com o simulador gravando, não espera o lock indefinidamente: se estourar, o executor desfaz o
-- arquivo e basta rodar `make migrate` de novo.
SET LOCAL lock_timeout = '5s';

ALTER TABLE core.proposta ADD COLUMN versao_politica VARCHAR(20);

COMMENT ON COLUMN core.proposta.versao_politica IS
    'Versão da política de crédito usada na decisão (ainda não preenchida pelo simulador).';
