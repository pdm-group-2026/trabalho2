-- Trabalho 1 (versão do repositório do T1). O modelo final do T1 foi um Random Forest no BigQuery ML;
-- o modelo servido no T2 e no Trabalho Final é o Random Forest do scikit-learn (notebooks/).
CREATE OR REPLACE MODEL `btc.btc_volatility_4h_model`
OPTIONS (
  MODEL_TYPE = 'BOOSTED_TREE_CLASSIFIER',
  INPUT_LABEL_COLS = ['high_volatility_4h'],
  DATA_SPLIT_METHOD = 'SEQ',
  DATA_SPLIT_COL = 'hour',
  DATA_SPLIT_EVAL_FRACTION = 0.20,
  MAX_ITERATIONS = 20,
  MAX_TREE_DEPTH = 3,
  LEARN_RATE = 0.05,
  EARLY_STOP = TRUE
) AS
SELECT
  hour,
  high_volatility_4h,

  return_1h,
  return_4h,
  return_8h,
  volatility_24h,

  volume_ratio_24h,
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
  AND volatility_24h IS NOT NULL;