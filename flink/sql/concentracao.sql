-- Job `concentracao` (regra emendada em 2026-12-13): originação recente de um segmento
-- (UF/modalidade) desproporcional à habitual.
--
-- Para cada fim de janela (passo de 1 dia simulado), a participação recente do segmento no
-- `valor_principal` originado nos últimos `concentracao.janela_recente_dias` é comparada com a
-- participação habitual nos `concentracao.janela_habitual_dias` anteriores (a mesma janela longa
-- sem os dias recentes). Dispara com razão ≥ `concentracao.razao_limite` e pelo menos
-- `concentracao.min_contratos` contratos recentes, e só se a janela recente não tiver linha do
-- retrato (op = r): o retrato alimenta a participação habitual, mas não alerta. Janelas disparadas
-- contíguas do mesmo segmento formam um episódio e geram um único alerta, com `alerta_id` sobre
-- `CONCENTRACAO|segmento:<UF>/<modalidade>|<fim da primeira janela>` (mesma técnica do `velocity`).
--
-- A fonte é a tabela `originacao` (uf, modalidade, valor_principal, op, ts), registrada pelo executor:
-- cada contrato inserido, uma vez, já com a UF do cliente e a modalidade e na ordem da contratação
-- (Originacao.java). Num acúmulo, lidos como duas tabelas Kafka e unidos por um join, os contratos
-- chegavam fora de ordem e as janelas os descartavam (ADR 014). `TEMPO DE EVENTO` declara `ts` como
-- tempo de evento, com watermark de 1 dia simulado.

TEMPO DE EVENTO contrato_segmento SOBRE originacao (ts, INTERVAL '1' DAY);

CREATE TEMPORARY VIEW segmento_janela AS
SELECT uf, modalidade, window_start, window_end, window_time,
  SUM(CASE WHEN ts >= window_end - INTERVAL '${concentracao.janela_recente_dias}' DAY
      THEN valor_principal ELSE CAST(0 AS DECIMAL(12, 2)) END) AS valor_recente,
  COUNT(CASE WHEN ts >= window_end - INTERVAL '${concentracao.janela_recente_dias}' DAY
      THEN 1 END) AS qtd_recente,
  COUNT(CASE WHEN ts >= window_end - INTERVAL '${concentracao.janela_recente_dias}' DAY
      AND op = 'r' THEN 1 END) AS retrato_recente,
  SUM(valor_principal) AS valor_total
FROM TABLE(HOP(TABLE contrato_segmento, DESCRIPTOR(ts), INTERVAL '1' DAY,
  INTERVAL '${concentracao.janela_habitual_dias}' DAY))
GROUP BY uf, modalidade, window_start, window_end, window_time;

CREATE TEMPORARY VIEW total_janela AS
SELECT window_start, window_end, window_time,
  SUM(CASE WHEN ts >= window_end - INTERVAL '${concentracao.janela_recente_dias}' DAY
      THEN valor_principal ELSE CAST(0 AS DECIMAL(12, 2)) END) AS valor_recente,
  SUM(valor_principal) AS valor_total
FROM TABLE(HOP(TABLE contrato_segmento, DESCRIPTOR(ts), INTERVAL '1' DAY,
  INTERVAL '${concentracao.janela_habitual_dias}' DAY))
GROUP BY window_start, window_end, window_time;

CREATE TEMPORARY VIEW participacoes AS
SELECT s.uf, s.modalidade, s.window_end AS fim, s.window_time AS tempo, s.qtd_recente,
  s.retrato_recente,
  CASE WHEN t.valor_recente > 0
    THEN CAST(s.valor_recente AS DECIMAL(38, 10)) / t.valor_recente END AS recente,
  CASE WHEN t.valor_total - t.valor_recente > 0
    THEN CAST(s.valor_total - s.valor_recente AS DECIMAL(38, 10)) / (t.valor_total - t.valor_recente)
  END AS habitual
FROM segmento_janela s JOIN total_janela t
  ON s.window_start = t.window_start AND s.window_end = t.window_end;

CREATE TEMPORARY VIEW janelas_disparadas AS
SELECT uf, modalidade, fim, tempo, qtd_recente, recente, habitual, recente / habitual AS razao
FROM participacoes
WHERE habitual > 0 AND recente / habitual >= ${concentracao.razao_limite}
  AND qtd_recente >= ${concentracao.min_contratos} AND retrato_recente = 0;

-- Um episódio por segmento: janelas disparadas a cada dia, intervalo de sessão de 2 dias.
CREATE TEMPORARY VIEW episodios AS
SELECT uf, modalidade, MIN(fim) AS primeiro_fim, MAX(fim) AS ultimo_fim, MAX(razao) AS razao,
  MAX(recente) AS recente, MIN(habitual) AS habitual, MAX(qtd_recente) AS qtd_recente
FROM janelas_disparadas
GROUP BY uf, modalidade, SESSION(tempo, INTERVAL '2' DAY);

CREATE TEMPORARY VIEW alertas_calc AS
SELECT
  alerta_id('CONCENTRACAO', 'segmento:' || uf || '/' || modalidade,
    DATE_FORMAT(primeiro_fim, 'yyyy-MM-dd''T''HH:mm:ss')) AS alerta_id,
  'CONCENTRACAO' AS tipo,
  CASE WHEN razao > ${concentracao.razao_critico} THEN 'CRITICO' ELSE 'ATENCAO' END AS severidade,
  'segmento' AS entidade_tipo,
  uf || '/' || modalidade AS entidade_id,
  CONCAT('originação recente de ', modalidade, ' em ', uf, ' ',
    CAST(CAST(razao AS DECIMAL(10, 2)) AS STRING), ' vezes a habitual') AS descricao,
  MAP['participacao_recente', CAST(CAST(recente AS DECIMAL(10, 4)) AS STRING),
      'participacao_habitual', CAST(CAST(habitual AS DECIMAL(10, 4)) AS STRING),
      'razao', CAST(CAST(razao AS DECIMAL(10, 4)) AS STRING),
      'contratos_recentes', CAST(qtd_recente AS STRING),
      'razao_limite', '${concentracao.razao_limite}'] AS metricas,
  'concentracao-v1' AS versao_regra,
  primeiro_fim - INTERVAL '${concentracao.janela_recente_dias}' DAY AS janela_inicio,
  ultimo_fim AS janela_fim,
  ultimo_fim AS detectado_em
FROM episodios;

CREATE TEMPORARY VIEW alertas_checados AS
SELECT *,
  CASE
    WHEN tipo IS NULL OR tipo NOT IN ('FAIXA_ATRASO', 'VELOCITY_CHECK', 'CONCENTRACAO')
      THEN 'tipo fora do enum'
    WHEN severidade IS NULL OR severidade NOT IN ('INFO', 'ATENCAO', 'CRITICO')
      THEN 'severidade fora do enum'
    WHEN entidade_tipo IS NULL OR entidade_tipo NOT IN ('contrato', 'cpf', 'dispositivo', 'segmento')
      THEN 'entidade_tipo fora do enum'
    WHEN alerta_id IS NULL OR entidade_id IS NULL OR descricao IS NULL OR versao_regra IS NULL
      OR detectado_em IS NULL
      THEN 'campo obrigatório nulo'
    ELSE CAST(NULL AS STRING)
  END AS erro
FROM alertas_calc;

CREATE TEMPORARY VIEW alertas_validos AS
SELECT alerta_id, tipo, severidade, entidade_tipo, entidade_id, descricao, metricas, versao_regra,
  janela_inicio, janela_fim, detectado_em
FROM alertas_checados WHERE erro IS NULL;

CREATE TEMPORARY VIEW alertas_invalidos AS
SELECT alerta_id, tipo, severidade, entidade_tipo, entidade_id, descricao, metricas, versao_regra,
  janela_inicio, janela_fim, detectado_em, erro
FROM alertas_checados WHERE erro IS NOT NULL;
