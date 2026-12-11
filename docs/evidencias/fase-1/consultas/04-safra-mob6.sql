-- SC-007: over30 no MOB 6 por safra (safras com 6 meses de vida). Esperado: 2025-04 no topo.
SELECT to_char(c.data_contratacao, 'YYYY-MM') AS safra,
       count(*) AS contratos,
       round(avg((EXISTS (
           SELECT 1 FROM core.parcela p
            WHERE p.contrato_id = c.contrato_id
              AND p.data_vencimento + 30 < (c.data_contratacao + interval '6 months')::date
              AND (p.data_pagamento IS NULL OR p.data_pagamento > p.data_vencimento + 30)
       ))::int), 4) AS over30_mob6
  FROM core.contrato c
 WHERE c.data_contratacao < DATE '2025-07-01'
 GROUP BY 1 ORDER BY 3 DESC;
