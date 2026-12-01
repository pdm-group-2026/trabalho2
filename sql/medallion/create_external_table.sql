-- Trabalho 1. Tabela externa sobre os Parquet diários de trades (BTCUSDT, Binance Futures),
-- baixados com binance.py. Troque o caminho gs:// pelo bucket do seu projeto.
CREATE OR REPLACE EXTERNAL TABLE
`btc.btc_trades_external`
OPTIONS (
  format = 'PARQUET',
  uris = [
    'gs://btc-pdm/parquet/cache/*.parquet'
  ]
);