-- US4: dias do ao vivo, parcelas vencidas sem pagamento e unicidade dos pagamentos.
SELECT 'dias_calendario' AS item, count(*)::text AS valor FROM core.calendario_operacional
UNION ALL SELECT 'ultimo_dia', max(data_referencia)::text FROM core.calendario_operacional
UNION ALL SELECT 'lacunas_no_calendario', (max(data_referencia) - min(data_referencia) + 1
                                           - count(*))::text FROM core.calendario_operacional
UNION ALL SELECT 'abertas_ja_vencidas', count(*)::text FROM core.parcela
            WHERE status = 'aberta'
              AND data_vencimento <= (SELECT max(data_referencia) FROM core.calendario_operacional)
UNION ALL SELECT 'pagamentos_duplicados', (count(*) - count(DISTINCT idempotency_key))::text
            FROM core.pagamento
UNION ALL SELECT 'parcelas_com_mais_de_um_pagamento', count(*)::text FROM (
            SELECT parcela_id FROM core.pagamento GROUP BY 1 HAVING count(*) > 1) d;
