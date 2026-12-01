-- Trabalho 1. Gold: 13 features + alvo high_volatility_4h (|retorno log em 4 h| >= 0,5%).
CREATE OR REPLACE TABLE `btc.btc_trades_gold`
PARTITION BY DATE(hour)
AS

WITH base_features AS (
  SELECT
    hour,
    open,
    high,
    low,
    close,

    trade_count,
    volume_btc,
    volume_usdt,
    taker_buy_volume_usdt,
    taker_sell_volume_usdt,
    order_flow_imbalance_usdt,
    vwap,

    SAFE_DIVIDE(
      order_flow_imbalance_usdt,
      volume_usdt
    ) AS order_flow_ratio,

    SAFE_DIVIDE(high - low, close)
      AS candle_range,

    SAFE_DIVIDE(close - open, open)
      AS candle_body,

    LOG(
      SAFE_DIVIDE(
        close,
        LAG(close, 1) OVER (ORDER BY hour)
      )
    ) AS return_1h,

    LOG(
      SAFE_DIVIDE(
        close,
        LAG(close, 4) OVER (ORDER BY hour)
      )
    ) AS return_4h,

    LOG(
      SAFE_DIVIDE(
        close,
        LAG(close, 8) OVER (ORDER BY hour)
      )
    ) AS return_8h,

    AVG(close) OVER (
      ORDER BY hour
      ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
    ) AS sma_4h,

    AVG(close) OVER (
      ORDER BY hour
      ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
    ) AS sma_24h,

    AVG(volume_usdt) OVER (
      ORDER BY hour
      ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
    ) AS avg_volume_24h

  FROM `btc.btc_trades_silver`
),

with_volatility AS (
  SELECT
    *,

    STDDEV_SAMP(return_1h) OVER (
      ORDER BY hour
      ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
    ) AS volatility_24h

  FROM base_features
),

with_future AS (
  SELECT
    *,

    LEAD(close, 4) OVER (
      ORDER BY hour
    ) AS future_close_4h

  FROM with_volatility
)

SELECT
  hour,

  open,
  high,
  low,
  close,

  trade_count,
  volume_btc,
  volume_usdt,
  taker_buy_volume_usdt,
  taker_sell_volume_usdt,
  order_flow_imbalance_usdt,
  vwap,
  order_flow_ratio,

  candle_range,
  candle_body,

  return_1h,
  return_4h,
  return_8h,
  volatility_24h,

  SAFE_DIVIDE(
    close - sma_4h,
    sma_4h
  ) AS distance_sma_4h,

  SAFE_DIVIDE(
    close - sma_24h,
    sma_24h
  ) AS distance_sma_24h,

  SAFE_DIVIDE(
    volume_usdt,
    avg_volume_24h
  ) AS volume_ratio_24h,

  EXTRACT(HOUR FROM hour) AS hour_of_day,
  EXTRACT(DAYOFWEEK FROM hour) AS day_of_week,

  SIN(
    2 * ACOS(-1) * EXTRACT(HOUR FROM hour) / 24
  ) AS hour_sin,

  COS(
    2 * ACOS(-1) * EXTRACT(HOUR FROM hour) / 24
  ) AS hour_cos,

  future_close_4h,

  LOG(
    SAFE_DIVIDE(
      future_close_4h,
      close
    )
  ) AS future_log_return_4h,

  CASE
    WHEN future_close_4h IS NULL THEN NULL
    WHEN future_close_4h >= close * 1.002 THEN 1
    WHEN future_close_4h <= close * 0.998 THEN 0
    ELSE NULL
  END AS direction_4h,

  CASE
    WHEN future_close_4h IS NULL THEN NULL
    WHEN ABS(
      LOG(SAFE_DIVIDE(future_close_4h, close))
    ) >= 0.005 THEN 1
    ELSE 0
  END AS high_volatility_4h

FROM with_future;