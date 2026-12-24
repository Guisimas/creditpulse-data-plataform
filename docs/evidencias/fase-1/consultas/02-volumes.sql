-- Carga histórica, cenário 1: volumes, calendário e tamanho do banco.
SELECT 'clientes' AS item, count(*)::text AS valor FROM core.cliente
UNION ALL SELECT 'propostas', count(*)::text FROM core.proposta
UNION ALL SELECT 'contratos', count(*)::text FROM core.contrato
UNION ALL SELECT 'parcelas', count(*)::text FROM core.parcela
UNION ALL SELECT 'pagamentos', count(*)::text FROM core.pagamento
UNION ALL SELECT 'dias_calendario', count(*)::text FROM core.calendario_operacional
UNION ALL SELECT 'primeiro_dia', min(data_referencia)::text FROM core.calendario_operacional
UNION ALL SELECT 'ultimo_dia', max(data_referencia)::text FROM core.calendario_operacional
UNION ALL SELECT 'soma_saldo_devedor', sum(saldo_devedor)::text FROM core.contrato
UNION ALL SELECT 'tamanho_banco', pg_size_pretty(pg_database_size(current_database()));
