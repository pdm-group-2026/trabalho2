-- Trabalho Final. Versão de 04_conferir_features_stream_batch.sql para o Airflow (BigQueryCheckOperator):
-- uma linha só, verdadeira quando todas as horas previstas têm as 13 features iguais às calculadas em
-- batch sobre a fita de velas (view btc_features_da_fita, mesmas regras da Gold do T1).
-- Vale também para os dias ingeridos depois do T1.
WITH p AS (
  SELECT * FROM `btc.btc_stream_previsoes`
  WHERE status = 'ok'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY hour ORDER BY processado_em DESC) = 1
),
conferencia AS (
  SELECT
    p.trade_count = f.trade_count
      AND ABS(p.return_1h - f.return_1h)               <= 1e-6 * ABS(f.return_1h) + 1e-12
      AND ABS(p.return_4h - f.return_4h)               <= 1e-6 * ABS(f.return_4h) + 1e-12
      AND ABS(p.return_8h - f.return_8h)               <= 1e-6 * ABS(f.return_8h) + 1e-12
      AND ABS(p.volatility_24h - f.volatility_24h)     <= 1e-6 * f.volatility_24h
      AND ABS(p.volume_ratio_24h - f.volume_ratio_24h) <= 1e-6 * f.volume_ratio_24h
      AND ABS(p.order_flow_ratio - f.order_flow_ratio) <= 1e-6 * ABS(f.order_flow_ratio) + 1e-12
      AND ABS(p.candle_range - f.candle_range)         <= 1e-6 * f.candle_range
      AND ABS(p.candle_body - f.candle_body)           <= 1e-6 * ABS(f.candle_body) + 1e-12
      AND p.hour_of_day = f.hour_of_day
      AND p.day_of_week = f.day_of_week AS iguais
  FROM p
  JOIN `btc.btc_features_da_fita` AS f USING (hour)
)
SELECT
  COUNTIF(NOT iguais) = 0 AS features_iguais_ao_batch
FROM conferencia;
