-- Trabalho 1. Bronze: trades tipados, particionados por dia e clusterizados por isBuyerMaker.
CREATE OR REPLACE TABLE
`btc.btc_trades_bronze`
PARTITION BY DATE(datetime)
CLUSTER BY isBuyerMaker
AS
SELECT
  CAST(id AS INT64) AS id,
  CAST(price AS FLOAT64) AS price,
  CAST(qty AS FLOAT64) AS qty,
  CAST(quoteQty AS FLOAT64) AS quoteQty,
  CAST(time AS INT64) AS time,
  CAST(isBuyerMaker AS BOOL) AS isBuyerMaker,
  datetime
FROM `btc.btc_trades_external`
WHERE datetime IS NOT NULL
  AND price > 0
  AND qty > 0
  AND quoteQty > 0;