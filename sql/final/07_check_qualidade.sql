-- Trabalho Final. Regras de qualidade das previsões. Usado pelo Airflow (BigQueryCheckOperator):
-- a tarefa falha se qualquer coluna da linha for falsa.
SELECT
  (SELECT COUNT(*) FROM `btc.btc_gold_previsoes`) > 0 AS tem_previsoes,
  (SELECT COUNT(*) = COUNT(DISTINCT hour) FROM `btc.btc_gold_previsoes`) AS uma_linha_por_hora,
  (SELECT COUNTIF(previsao NOT IN (0, 1)) = 0 FROM `btc.btc_gold_previsoes`) AS previsao_binaria,
  (SELECT COUNTIF(n_minutos != 60) = 0 FROM `btc.btc_gold_previsoes`) AS so_horas_completas,
  -- menos de 20% de erros da API nas horas processadas nas últimas 2 horas, olhando a tentativa
  -- mais recente de cada hora (uma hora que falhou e foi reprocessada com sucesso conta como ok)
  (SELECT COALESCE(SAFE_DIVIDE(COUNTIF(status = 'erro_api'), COUNTIF(status IN ('ok', 'erro_api'))), 0) < 0.2
   FROM (
     SELECT status
     FROM `btc.btc_stream_previsoes`
     WHERE processado_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR)
     QUALIFY ROW_NUMBER() OVER (PARTITION BY hour ORDER BY processado_em DESC) = 1
   )) AS poucos_erros_api;
