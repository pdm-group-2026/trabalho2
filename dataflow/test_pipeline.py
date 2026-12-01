"""Testes da lógica do pipeline, sem nuvem: python dataflow/test_pipeline.py

1. Bronze e Silver: duas horas, uma completa (60 velas fora de ordem) e uma com um minuto faltando.
2. Features: as 13 features calculadas no Dataflow contra uma reimplementação das janelas do SQL
   (LAG, AVG e STDDEV_SAMP com ROWS BETWEEN 23 PRECEDING AND CURRENT ROW).
3. Chamada à API: sucesso, novas tentativas, erro definitivo, erro de rede e token vencido.
4. Ponta a ponta: 26 horas de velas de 1 minuto -> 24 horas acumulando histórico e 2 previsões.
"""
import json
import math
import os
import random
import sys
from datetime import datetime, timedelta, timezone

import apache_beam as beam
import numpy as np
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pipeline import (  # noqa: E402
    FEATURES, ClassificarNaApi, calcular_features, evento_da_hora, eventos_com_features,
    mensagem_para_bronze, velas_de_1_hora,
)


def vela(minuto, i):
    preco = 100.0 + i
    return {"minute": minuto.strftime("%Y-%m-%dT%H:%M:%SZ"), "open": preco, "high": preco + 0.5,
            "low": preco - 0.5, "close": preco + 0.25, "trade_count": 10, "volume_btc": 1.0,
            "volume_usdt": preco, "taker_buy_volume_usdt": preco * 0.6, "sum_price_qty": preco}


BASE = datetime(2026, 6, 27, 8, 0, tzinfo=timezone.utc)
HORA_CHEIA = [vela(BASE + timedelta(minutes=i), i) for i in range(60)]
HORA_COM_BURACO = [vela(BASE + timedelta(hours=1, minutes=i), 60 + i) for i in range(60) if i != 30]
random.seed(2)
random.shuffle(HORA_CHEIA)


def opcoes_streaming():
    opcoes = PipelineOptions()
    opcoes.view_as(StandardOptions).streaming = True
    return opcoes


# ---------- 1. Bronze e Silver (Trabalho 2) ----------

def conferir_silver(saida):
    por_hora = {linha["hour"]: linha for linha in saida}
    assert len(saida) == 2, f"esperava 2 linhas, veio: {[(l['hour'], l['n_minutos']) for l in saida]}"
    h8 = por_hora["2026-06-27 08:00:00 UTC"]
    volume = sum(100.0 + i for i in range(60))
    assert h8["n_minutos"] == 60
    assert h8["open"] == 100.0 and h8["close"] == 159.25, "abertura/fechamento fora de ordem"
    assert h8["high"] == 159.5 and h8["low"] == 99.5 and h8["trade_count"] == 600
    assert math.isclose(h8["vwap"], volume / 60)
    assert math.isclose(h8["order_flow_imbalance_usdt"], 0.2 * volume)
    assert por_hora["2026-06-27 09:00:00 UTC"]["n_minutos"] == 59


def testar_silver():
    stream = (TestStream()
              .add_elements(HORA_CHEIA[:30]).advance_processing_time(5)
              .add_elements(HORA_CHEIA[30:] + HORA_COM_BURACO[:10]).advance_processing_time(5)
              .add_elements(HORA_COM_BURACO[10:]).advance_processing_time(500)
              .advance_watermark_to_infinity())
    with beam.Pipeline(options=opcoes_streaming()) as p:
        assert_that(velas_de_1_hora(p | stream, espera_hora=120), conferir_silver)
    print("ok: silver")


def testar_bronze():
    class Mensagem:  # imita o PubsubMessage
        data = json.dumps(HORA_COM_BURACO[0]).encode()
        message_id = "123"
    linha = mensagem_para_bronze(Mensagem())
    assert linha["minute"] == "2026-06-27 09:00:00 UTC"
    assert linha["message_id"] == "123" and linha["trade_count"] == 10
    print("ok: bronze")


# ---------- 2. Features iguais às do SQL ----------

def velas_horarias(n, inicio=datetime(2026, 6, 25, 12, tzinfo=timezone.utc), semente=7):
    """n velas de 1 h seguidas, com preços e volumes aleatórios (formato da btc_stream_silver)."""
    rng = random.Random(semente)
    preco, velas = 60000.0, []
    for i in range(n):
        abertura = preco
        preco *= math.exp(rng.gauss(0, 0.004))
        volume = rng.uniform(5e7, 3e8)
        compra = volume * rng.uniform(0.3, 0.7)
        velas.append({
            "hour": (inicio + timedelta(hours=i)).strftime("%Y-%m-%d %H:%M:%S UTC"),
            "open": abertura, "close": preco,
            "high": max(abertura, preco) * (1 + rng.uniform(0, 0.003)),
            "low": min(abertura, preco) * (1 - rng.uniform(0, 0.003)),
            "trade_count": rng.randint(50_000, 200_000), "volume_usdt": volume,
            "order_flow_imbalance_usdt": 2 * compra - volume, "n_minutos": 60,
        })
    return velas


def features_como_no_sql(velas):
    """Reimplementação vetorizada das janelas da btc_trades_gold, linha a linha (numpy)."""
    close = np.array([v["close"] for v in velas])
    volume = np.array([v["volume_usdt"] for v in velas])
    lag = lambda arr, n: np.concatenate([np.full(n, np.nan), arr[:-n]])  # noqa: E731
    r1, r4, r8 = np.log(close / lag(close, 1)), np.log(close / lag(close, 4)), np.log(close / lag(close, 8))
    saida = []
    for i, v in enumerate(velas):
        if i < 24:
            saida.append(None)
            continue
        dt = datetime.strptime(v["hour"], "%Y-%m-%d %H:%M:%S UTC")
        saida.append({
            "return_1h": r1[i], "return_4h": r4[i], "return_8h": r8[i],
            "volatility_24h": float(np.std(r1[i - 23:i + 1], ddof=1)),
            "volume_ratio_24h": volume[i] / volume[i - 23:i + 1].mean(),
            "trade_count": v["trade_count"],
            "order_flow_ratio": v["order_flow_imbalance_usdt"] / v["volume_usdt"],
            "candle_range": (v["high"] - v["low"]) / v["close"],
            "candle_body": (v["close"] - v["open"]) / v["open"],
            "hour_of_day": dt.hour, "day_of_week": (dt.weekday() + 1) % 7 + 1,
            "hour_sin": np.sin(2 * np.arccos(-1) * dt.hour / 24),
            "hour_cos": np.cos(2 * np.arccos(-1) * dt.hour / 24),
        })
    return saida


def testar_features_iguais_ao_sql():
    velas = velas_horarias(40)
    por_hora = {v["hour"]: v for v in velas}
    esperado = features_como_no_sql(velas)
    for i, v in enumerate(velas):
        obtido, faltando = calcular_features(v["hour"], por_hora)
        if i < 24:
            assert obtido is None and faltando == 24 - i, (i, faltando)
            continue
        assert list(obtido) == FEATURES, "ordem das features diferente do treino"
        for nome in FEATURES:
            assert math.isclose(obtido[nome], esperado[i][nome], rel_tol=1e-12, abs_tol=1e-15), \
                (v["hour"], nome, obtido[nome], esperado[i][nome])
    # 27/06/2026 é sábado (DAYOFWEEK = 7); 28/06/2026, domingo (DAYOFWEEK = 1)
    sabado = calcular_features("2026-06-27 00:00:00 UTC", por_hora)[0]
    assert sabado["day_of_week"] == 7 and sabado["hour_of_day"] == 0
    longas = velas_horarias(70)
    domingo = calcular_features("2026-06-28 03:00:00 UTC", {v["hour"]: v for v in longas})[0]
    assert domingo["day_of_week"] == 1 and domingo["hour_of_day"] == 3
    print("ok: 13 features iguais às janelas do SQL em 16 horas")


def testar_status_do_evento():
    velas = velas_horarias(30)
    por_hora = {v["hour"]: v for v in velas}
    assert evento_da_hora(velas[29], por_hora)["status"] == "pronta"
    assert evento_da_hora(velas[10], por_hora)["status"] == "sem_historico"
    incompleta = dict(velas[29], n_minutos=59)
    assert evento_da_hora(incompleta, por_hora)["status"] == "hora_incompleta"
    sem_volume = dict(velas[29], volume_usdt=0.0)
    assert evento_da_hora(sem_volume, {**por_hora, sem_volume["hour"]: sem_volume})["status"] == "features_invalidas"
    buraco = {h: v for h, v in por_hora.items() if h != velas[20]["hour"]}
    assert evento_da_hora(velas[29], buraco)["status"] == "sem_historico"
    print("ok: status do evento (pronta, sem histórico, hora incompleta, features inválidas)")


# ---------- 3. Chamada à API ----------

class ApiFalsa:
    """Imita o POST /prever/features. `roteiro` = lista de respostas, uma por chamada."""

    def __init__(self, roteiro):
        self.roteiro, self.chamadas = list(roteiro), []

    def __call__(self, url, corpo, token, timeout):
        self.chamadas.append((url, corpo, token))
        resposta = self.roteiro.pop(0) if len(self.roteiro) > 1 else self.roteiro[0]
        if isinstance(resposta, Exception):
            raise resposta
        return resposta


def classificar(evento, roteiro, tokens=None):
    api = ApiFalsa(roteiro)
    tokens = tokens if tokens is not None else []
    fn = ClassificarNaApi("https://api.exemplo/", tentativas=3, espera_inicial=0, postar=api,
                          obter_token=lambda aud: tokens.append(aud) or f"token{len(tokens)}")
    fn.setup()
    saida = list(fn.process(dict(evento)))
    assert len(saida) == 1
    return saida[0], api


def testar_classificar_na_api():
    velas = velas_horarias(30)
    evento = evento_da_hora(velas[29], {v["hour"]: v for v in velas})
    ok = (200, {"previsao": 1, "significado": "alta volatilidade"})

    saida, api = classificar(evento, [ok])
    assert saida["status"] == "ok" and saida["previsao"] == 1 and saida["tentativas"] == 1
    url, corpo, token = api.chamadas[0]
    assert url == "https://api.exemplo/prever/features" and token == "token1"
    assert list(corpo["features"]) == FEATURES and all(isinstance(x, float) for x in corpo["features"].values())

    saida, api = classificar(evento, [(503, "Vertex fora"), (503, "Vertex fora"), ok])
    assert saida["status"] == "ok" and saida["tentativas"] == 3, "deveria tentar de novo após 503"

    saida, api = classificar(evento, [(503, "Vertex fora")])
    assert saida["status"] == "erro_api" and saida["tentativas"] == 3 and "HTTP 503" in saida["erro"]

    saida, api = classificar(evento, [(422, {"detail": "feature ausente"})])
    assert saida["status"] == "erro_api" and saida["tentativas"] == 1, "422 não deve ser repetido"

    saida, api = classificar(evento, [TimeoutError("lento"), ok])
    assert saida["status"] == "ok" and saida["tentativas"] == 2

    tokens = []
    saida, api = classificar(evento, [(401, "token vencido"), ok], tokens)
    assert saida["status"] == "ok" and len(tokens) == 2, "401 deve renovar o token"

    pulado, api = classificar(evento_da_hora(velas[5], {v["hour"]: v for v in velas}), [ok])
    assert pulado["status"] == "sem_historico" and not api.chamadas, "sem histórico não chama a API"
    print("ok: API (sucesso, 503 com novas tentativas, 422 sem repetir, timeout, token renovado)")


# ---------- 4. Ponta a ponta no Beam ----------

def postar_falso(url, corpo, token, timeout):
    """API falsa serializável para o pipeline: devolve a ordem das features recebidas."""
    f = corpo["features"]
    return 200, {"previsao": int(f["volatility_24h"] > 0.003), "significado": ",".join(f)}


def minutos_de(n_horas, inicio=datetime(2026, 6, 25, 12, tzinfo=timezone.utc)):
    rng = random.Random(3)
    preco, saida = 60000.0, []
    for m in range(n_horas * 60):
        abertura = preco
        preco *= math.exp(rng.gauss(0, 0.0006))
        volume = rng.uniform(1e6, 5e6)
        saida.append({"minute": (inicio + timedelta(minutes=m)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                      "open": abertura, "high": max(abertura, preco) * 1.0002,
                      "low": min(abertura, preco) * 0.9998, "close": preco, "trade_count": 1000,
                      "volume_btc": volume / preco, "volume_usdt": volume,
                      "taker_buy_volume_usdt": volume * rng.uniform(0.3, 0.7), "sum_price_qty": volume})
    return saida


def conferir_previsoes(eventos):
    eventos = sorted(eventos, key=lambda e: e["hour"])
    status = [e["status"] for e in eventos]
    assert len(eventos) == 26, f"esperava 26 horas, veio {len(eventos)}"
    assert status[:24] == ["sem_historico"] * 24, status
    assert status[24:] == ["ok", "ok"], status
    for e in eventos[24:]:
        assert e["significado"] == ",".join(FEATURES), "a API recebeu as features fora de ordem"
        assert e["previsao"] in (0, 1) and e["n_minutos"] == 60 and e["latencia_ms"] is not None


def testar_previsao_ponta_a_ponta():
    minutos = minutos_de(26)
    stream = TestStream()
    for hora in range(26):                       # uma hora de mercado por vez, como no replay
        stream = stream.add_elements(minutos[hora * 60:(hora + 1) * 60]).advance_processing_time(1)
    stream = stream.advance_watermark_to_infinity()
    with beam.Pipeline(options=opcoes_streaming()) as p:
        silver = velas_de_1_hora(p | stream, espera_hora=120)
        previsoes = (eventos_com_features(silver)
                     | beam.ParDo(ClassificarNaApi("https://api.exemplo", espera_inicial=0,
                                                   postar=postar_falso, obter_token=lambda aud: "t")))
        assert_that(previsoes, conferir_previsoes)
    print("ok: ponta a ponta (24 horas acumulando histórico, depois previsão a cada hora)")


if __name__ == "__main__":
    testar_bronze()
    testar_silver()
    testar_features_iguais_ao_sql()
    testar_status_do_evento()
    testar_classificar_na_api()
    testar_previsao_ponta_a_ponta()
    print("todos os testes passaram")
