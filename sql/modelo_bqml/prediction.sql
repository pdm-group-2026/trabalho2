WITH predictions AS (
  SELECT
    hour,
    high_volatility_4h AS actual_label,
    predicted_high_volatility_4h AS predicted_label,

    (
      SELECT prob
      FROM UNNEST(predicted_high_volatility_4h_probs)
      WHERE CAST(label AS INT64)
        = predicted_high_volatility_4h
    ) AS confidence

  FROM ML.PREDICT(
    MODEL `btc.btc_volatility_4h_random_forest`,
    (
      SELECT
        hour,
        high_volatility_4h,

        return_1h,
        return_4h,
        return_8h,
        volatility_24h,
        volume_ratio_24h,
        volume_btc,
        volume_usdt,
        trade_count,
        order_flow_ratio,
        candle_range,
        candle_body,
        hour_of_day,
        day_of_week,
        hour_sin,
        hour_cos

      FROM `btc.btc_trades_gold`
      WHERE high_volatility_4h IS NOT NULL
        AND return_8h IS NOT NULL
        AND volatility_24h IS NOT NULL
    )
  )
),

one_per_day AS (
  SELECT
    *,
    DATE(hour) AS prediction_date
  FROM predictions
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY DATE(hour)
    ORDER BY hour DESC
  ) = 1
)

SELECT
  prediction_date,
  hour,
  actual_label,
  predicted_label,
  ROUND(confidence, 4) AS confidence,

  IF(actual_label = predicted_label, 'CORRECT', 'WRONG')
    AS result

FROM one_per_day
ORDER BY prediction_date DESC
LIMIT 29;