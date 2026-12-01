-- Trabalho Final. Desempenho do modelo em produção, por dia de mercado: base para o painel e para
-- decidir se o modelo continua confiável. Reconstruída pelo Airflow depois da Gold das previsões.
CREATE OR REPLACE TABLE `btc.btc_gold_desempenho_diario` AS
SELECT
  DATE(hour) AS dia,
  COUNT(*) AS horas_previstas,
  COUNTIF(real IS NOT NULL) AS horas_com_resultado,
  COUNTIF(previsao = 1) AS alertas_emitidos,
  COUNTIF(real = 1) AS horas_agitadas,
  SUM(acertou) AS acertos,
  ROUND(SAFE_DIVIDE(SUM(acertou), COUNTIF(real IS NOT NULL)), 3) AS acuracia,
  -- quando o modelo avisa "vai ter volatilidade", com que frequência acerta
  ROUND(SAFE_DIVIDE(COUNTIF(previsao = 1 AND real = 1), COUNTIF(previsao = 1 AND real IS NOT NULL)), 3) AS precisao,
  -- das horas que foram agitadas, quantas o modelo avisou
  ROUND(SAFE_DIVIDE(COUNTIF(previsao = 1 AND real = 1), COUNTIF(real = 1)), 3) AS recall,
  CAST(ROUND(AVG(latencia_ms)) AS INT64) AS latencia_media_ms,
  MAX(latencia_ms) AS latencia_max_ms
FROM `btc.btc_gold_previsoes`
GROUP BY dia;
