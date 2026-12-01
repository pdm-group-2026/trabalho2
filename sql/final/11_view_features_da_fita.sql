-- Trabalho Final. As 13 features calculadas em batch a partir da fita de velas de 1 minuto
-- (btc_klines_1m), com as mesmas regras da Gold do Trabalho 1 (sql/medallion/silver_to_gold.sql).
--
-- Por que existe: é a referência exata para conferir o que o Dataflow calcula no stream.
-- A fita e o stream desempatam trades do mesmo milissegundo pelo id; a Silver do T1 não tem
-- desempate fixo. Em horas agitadas (ex.: 26/06/2026, ordens grandes viram dezenas de trades no
-- mesmo milissegundo) o fechamento do T1 chega a diferir US$ 1,80, e a volatilidade 0,06%.
-- Contra esta view, stream e batch têm que bater até o arredondamento (1e-6).
-- Cobre também os dias trazidos pela DAG btc_ingestao_binance, que não existem no T1.
CREATE OR REPLACE VIEW `btc.btc_features_da_fita` AS
WITH velas_1h AS (
  SELECT
    TIMESTAMP_TRUNC(minute, HOUR) AS hour,
    ARRAY_AGG(open ORDER BY minute LIMIT 1)[OFFSET(0)] AS open,
    MAX(high) AS high,
    MIN(low) AS low,
    ARRAY_AGG(close ORDER BY minute DESC LIMIT 1)[OFFSET(0)] AS close,
    SUM(trade_count) AS trade_count,
    SUM(volume_usdt) AS volume_usdt,
    SUM(taker_buy_volume_usdt) AS taker_buy_volume_usdt,
    COUNT(*) AS n_minutos
  FROM `btc.btc_klines_1m`
  GROUP BY hour
),
base AS (
  SELECT
    hour,
    n_minutos,
    trade_count,
    LN(close / LAG(close, 1) OVER (ORDER BY hour)) AS return_1h,
    LN(close / LAG(close, 4) OVER (ORDER BY hour)) AS return_4h,
    LN(close / LAG(close, 8) OVER (ORDER BY hour)) AS return_8h,
    SAFE_DIVIDE(volume_usdt, AVG(volume_usdt) OVER (ORDER BY hour ROWS BETWEEN 23 PRECEDING AND CURRENT ROW))
      AS volume_ratio_24h,
    SAFE_DIVIDE(2 * taker_buy_volume_usdt - volume_usdt, volume_usdt) AS order_flow_ratio,
    SAFE_DIVIDE(high - low, close) AS candle_range,
    SAFE_DIVIDE(close - open, open) AS candle_body
  FROM velas_1h
)
SELECT
  hour,
  n_minutos,
  return_1h,
  return_4h,
  return_8h,
  STDDEV_SAMP(return_1h) OVER (ORDER BY hour ROWS BETWEEN 23 PRECEDING AND CURRENT ROW) AS volatility_24h,
  volume_ratio_24h,
  trade_count,
  order_flow_ratio,
  candle_range,
  candle_body,
  EXTRACT(HOUR FROM hour) AS hour_of_day,
  EXTRACT(DAYOFWEEK FROM hour) AS day_of_week,
  SIN(2 * ACOS(-1) * EXTRACT(HOUR FROM hour) / 24) AS hour_sin,
  COS(2 * ACOS(-1) * EXTRACT(HOUR FROM hour) / 24) AS hour_cos
FROM base;
