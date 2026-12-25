-- Carga histórica, cenário 5: maior número de propostas do mesmo CPF e do mesmo dispositivo em 10 minutos,
-- e volume diário de pessoal na BA dentro e fora da janela de concentração.
SELECT 'max_por_cliente_10min' AS item, max(n)::text AS valor FROM (
  SELECT count(*) OVER (PARTITION BY cliente_id ORDER BY criado_em
                        RANGE BETWEEN interval '10 minutes' PRECEDING AND CURRENT ROW) AS n
    FROM core.proposta) a
UNION ALL
SELECT 'max_por_dispositivo_10min', max(n)::text FROM (
  SELECT count(*) OVER (PARTITION BY dispositivo_id ORDER BY criado_em
                        RANGE BETWEEN interval '10 minutes' PRECEDING AND CURRENT ROW) AS n
    FROM core.proposta) b
UNION ALL
SELECT 'pessoal_ba_por_dia_na_janela',
       round(count(*) FILTER (WHERE (p.criado_em AT TIME ZONE 'America/Sao_Paulo')::date
                              BETWEEN '2025-09-01' AND '2025-09-21') / 21.0, 2)::text
  FROM core.proposta p JOIN core.cliente c USING (cliente_id) JOIN core.produto pr USING (produto_id)
 WHERE c.uf = 'BA' AND pr.modalidade = 'pessoal'
UNION ALL
SELECT 'pessoal_ba_por_dia_fora_da_janela',
       round(count(*) FILTER (WHERE (p.criado_em AT TIME ZONE 'America/Sao_Paulo')::date
                              NOT BETWEEN '2025-09-01' AND '2025-09-21'
                              AND p.criado_em < timestamptz '2026-01-01 03:00Z') / 344.0, 2)::text
  FROM core.proposta p JOIN core.cliente c USING (cliente_id) JOIN core.produto pr USING (produto_id)
 WHERE c.uf = 'BA' AND pr.modalidade = 'pessoal';
