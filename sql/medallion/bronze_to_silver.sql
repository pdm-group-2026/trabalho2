-- Trabalho 1. Silver: uma linha por hora (OHLCV, fluxo comprador/vendedor, VWAP).
CREATE OR REPLACE TABLE `btc.btc_trades_silver`
PARTITION BY DATE(hour)
AS
SELECT
  TIMESTAMP_TRUNC(datetime, HOUR) AS hour,

  ARRAY_AGG(price ORDER BY datetime ASC LIMIT 1)[OFFSET(0)]
    AS open,

  MAX(price) AS high,
  MIN(price) AS low,

  ARRAY_AGG(price ORDER BY datetime DESC LIMIT 1)[OFFSET(0)]
    AS close,

  COUNT(*) AS trade_count,
  SUM(qty) AS volume_btc,
  SUM(quoteQty) AS volume_usdt,

  SUM(IF(NOT isBuyerMaker, quoteQty, 0))
    AS taker_buy_volume_usdt,

  SUM(IF(isBuyerMaker, quoteQty, 0))
    AS taker_sell_volume_usdt,

  SUM(IF(NOT isBuyerMaker, quoteQty, -quoteQty))
    AS order_flow_imbalance_usdt,

  SAFE_DIVIDE(
    SUM(price * qty),
    SUM(qty)
  ) AS vwap

FROM `btc.btc_trades_bronze`
WHERE datetime IS NOT NULL
  AND price > 0
  AND qty > 0
  AND quoteQty > 0
GROUP BY hour;