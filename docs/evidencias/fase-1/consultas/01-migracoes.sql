-- US2: conferência do schema core e da preparação para CDC (quickstart, passo 3).
SELECT 'tabelas_core' AS item, count(*)::text AS valor
  FROM information_schema.tables WHERE table_schema = 'core'
UNION ALL
SELECT 'tabelas_publicacao', count(*)::text
  FROM pg_publication_tables WHERE pubname = 'creditpulse_pub'
UNION ALL
SELECT 'replica_identity_' || relname, relreplident::text
  FROM pg_class WHERE relname IN ('contrato', 'parcela') AND relnamespace = 'core'::regnamespace
UNION ALL
SELECT 'debezium_replicacao_login', rolreplication::text || ',' || rolcanlogin::text
  FROM pg_roles WHERE rolname = 'debezium'
UNION ALL
SELECT 'produtos', count(*)::text FROM core.produto
UNION ALL
SELECT 'migracoes_aplicadas', string_agg(versao::text, ',' ORDER BY versao)
  FROM public.migracao_aplicada;
