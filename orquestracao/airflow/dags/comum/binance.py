"""Velas de 1 minuto do BTCUSDT (Binance Futures USD-M) do repositório público data.binance.vision.

É o mesmo mercado dos trades do Trabalho 1 (futures/um), mas o arquivo diário de velas tem
~60 KB, contra centenas de MB de trades: estender a fita até ontem leva segundos e quase não
custa nada. Cada linha vira o formato da btc_klines_1m, a tabela que o simulador reproduz.

Funções puras (sem Airflow e sem GCP), testadas em tests/test_binance.py.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import time
import zipfile
from datetime import date, datetime, timezone

URL_BASE = "https://data.binance.vision/data/futures/um/daily/klines"

# Ordem das colunas do CSV de velas (documentação do binance-public-data).
COLUNAS = ["open_time", "open", "high", "low", "close", "volume", "close_time", "quote_volume",
           "count", "taker_buy_volume", "taker_buy_quote_volume", "ignore"]

# Esquema da btc_klines_1m (sql/streaming/01_klines_1m.sql), na mesma ordem.
ESQUEMA_BQ = [("minute", "TIMESTAMP"), ("open", "FLOAT64"), ("high", "FLOAT64"), ("low", "FLOAT64"),
              ("close", "FLOAT64"), ("trade_count", "INT64"), ("volume_btc", "FLOAT64"),
              ("volume_usdt", "FLOAT64"), ("taker_buy_volume_usdt", "FLOAT64"), ("sum_price_qty", "FLOAT64")]

MINUTOS_POR_DIA = 1440


class ArquivoNaoPublicado(Exception):
    """A Binance ainda não publicou o arquivo (o de cada dia sai no dia seguinte)."""


def url_do_dia(dia: date, simbolo: str = "BTCUSDT") -> str:
    return f"{URL_BASE}/{simbolo}/1m/{simbolo}-1m-{dia.isoformat()}.zip"


def baixar(url: str, timeout: float = 60.0, tentativas: int = 4, espera: float = 2.0) -> bytes:
    """GET com novas tentativas (espera 2 s, 4 s, 8 s) para erro de rede, 429 e 5xx.

    404 vira ArquivoNaoPublicado (o dia ainda não saiu); outros 4xx e as tentativas esgotadas
    viram RuntimeError com o motivo.
    """
    import requests

    erro = ""
    for tentativa in range(1, tentativas + 1):
        try:
            resposta = requests.get(url, timeout=timeout)
        except requests.RequestException as exc:
            erro = f"{type(exc).__name__}: {exc}"
        else:
            if resposta.status_code == 200:
                return resposta.content
            if resposta.status_code == 404:
                raise ArquivoNaoPublicado(url)
            erro = f"HTTP {resposta.status_code}: {resposta.text[:200]}"
            if resposta.status_code != 429 and resposta.status_code < 500:
                break                      # erro do pedido: repetir não adianta
        if tentativa < tentativas:
            time.sleep(espera * 2 ** (tentativa - 1))
    raise RuntimeError(f"falha ao baixar {url} ({tentativa} tentativa(s)): {erro}")


def conferir_checksum(conteudo: bytes, texto_checksum: str) -> str:
    """O .CHECKSUM traz 'sha256  nome.zip'. Levanta ValueError se o download veio corrompido."""
    esperado = texto_checksum.split()[0].strip().lower() if texto_checksum.strip() else ""
    obtido = hashlib.sha256(conteudo).hexdigest()
    if obtido != esperado:
        raise ValueError(f"checksum não confere: esperado {esperado or '(vazio)'}, obtido {obtido}")
    return obtido


def _minuto(abertura: str) -> str:
    instante = int(abertura)
    if instante >= 10**14:   # microssegundos (formato novo que a Binance adotou no spot em 2025)
        instante //= 1000
    return datetime.fromtimestamp(instante / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def ler_velas(conteudo_zip: bytes, dia: date) -> list[dict]:
    """Lê o CSV de dentro do zip e devolve as velas no formato da btc_klines_1m, já validadas."""
    with zipfile.ZipFile(io.BytesIO(conteudo_zip)) as arquivo:
        csvs = [nome for nome in arquivo.namelist() if nome.endswith(".csv")]
        if len(csvs) != 1:
            raise ValueError(f"esperava 1 CSV no zip, veio {arquivo.namelist()}")
        texto = arquivo.read(csvs[0]).decode("utf-8")

    velas = []
    for linha in csv.reader(io.StringIO(texto)):
        if not linha or not linha[0].strip().isdigit():
            continue                       # cabeçalho (os arquivos recentes têm) ou linha vazia
        if len(linha) < len(COLUNAS) - 1:
            raise ValueError(f"linha com {len(linha)} colunas: {linha}")
        campo = dict(zip(COLUNAS, linha, strict=False))   # a coluna final "ignore" pode faltar
        volume_usdt = float(campo["quote_volume"])
        velas.append({
            "minute": _minuto(campo["open_time"]),
            "open": float(campo["open"]),
            "high": float(campo["high"]),
            "low": float(campo["low"]),
            "close": float(campo["close"]),
            "trade_count": int(campo["count"]),
            "volume_btc": float(campo["volume"]),
            "volume_usdt": volume_usdt,
            "taker_buy_volume_usdt": float(campo["taker_buy_quote_volume"]),
            # soma de preço x quantidade dos trades = soma do quoteQty = volume em USDT
            "sum_price_qty": volume_usdt,
        })
    validar(velas, dia)
    return velas


def validar(velas: list[dict], dia: date) -> None:
    """Regras de qualidade de um dia de velas. Levanta ValueError listando todos os problemas.

    Dia com menos de 1440 minutos não é erro aqui (a Binance pode ter minutos sem negociação);
    a contagem segue para o resumo da DAG e para a checagem no BigQuery.
    """
    problemas = []
    if not velas:
        problemas.append("nenhuma vela")
    minutos = [v["minute"] for v in velas]
    if len(set(minutos)) != len(minutos):
        problemas.append(f"{len(minutos) - len(set(minutos))} minuto(s) repetido(s)")
    fora = [m for m in minutos if not m.startswith(dia.isoformat())]
    if fora:
        problemas.append(f"{len(fora)} vela(s) fora do dia {dia}, ex.: {fora[0]}")
    ohlc = [v["minute"] for v in velas
            if min(v["open"], v["high"], v["low"], v["close"]) <= 0
            or v["high"] < max(v["open"], v["close"]) or v["low"] > min(v["open"], v["close"])]
    if ohlc:
        problemas.append(f"{len(ohlc)} vela(s) com OHLC incoerente, ex.: {ohlc[0]}")
    volume = [v["minute"] for v in velas
              if v["trade_count"] < 0 or v["volume_usdt"] < 0 or v["taker_buy_volume_usdt"] < 0
              or v["taker_buy_volume_usdt"] > v["volume_usdt"] * (1 + 1e-9)]
    if volume:
        problemas.append(f"{len(volume)} vela(s) com volume incoerente, ex.: {volume[0]}")
    if problemas:
        raise ValueError(f"velas de {dia} recusadas: " + "; ".join(problemas))


def para_ndjson(velas: list[dict]) -> str:
    """Uma vela por linha em JSON: o formato do load job do BigQuery."""
    return "".join(json.dumps(vela) + "\n" for vela in velas)
