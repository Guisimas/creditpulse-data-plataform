-- SC-007: contratos com parcela vencida há mais de 90 dias em 2025-12-31, por modalidade.
-- Esperado: cartao > pessoal > consignado.
SELECT p.modalidade,
       round(avg((EXISTS (SELECT 1 FROM core.parcela pa
                           WHERE pa.contrato_id = c.contrato_id AND pa.status = 'vencida'
                             AND pa.data_vencimento < DATE '2025-12-31' - 90))::int), 4)
         AS taxa_over90
  FROM core.contrato c JOIN core.produto p USING (produto_id)
 GROUP BY 1 ORDER BY 2 DESC;
