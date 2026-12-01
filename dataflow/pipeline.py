"""Pipeline de streaming do Trabalho Final: Pub/Sub -> Bronze, Silver e previsões no BigQuery.

Cada mensagem do tópico btc-klines é uma vela de 1 minuto (JSON validado pelo schema).
O pipeline tem três ramos:

  Bronze   -> cada vela de 1 minuto, crua, gravada assim que é consumida
              (prova de que o stream gerado é de fato consumido).
  Silver   -> velas de 1 hora, com as mesmas regras da btc_trades_silver do Trabalho 1.
              As velas são agrupadas pela hora que vem DENTRO da mensagem (campo minute),
              e a vela da hora é emitida assim que chegam os seus 60 minutos. Se a hora tiver
              um buraco nos dados, ela é emitida após `--espera_hora` segundos.
  Previsão -> (Trabalho Final) cada vela de 1 hora fechada vira um evento enriquecido:
              1. o estado do Dataflow guarda as últimas horas e calcula as 13 features
                 com as mesmas fórmulas da btc_trades_gold (precisa da hora e das 24 anteriores);
              2. o evento é classificado pela API REST no Cloud Run (POST /prever/features),
                 com token de identidade, timeout e novas tentativas com espera crescente;
              3. a resposta (previsão e significado) é anexada ao evento, que vai para
                 btc_stream_previsoes. Erros da API viram status, não derrubam o pipeline.
"""
import argparse
import json
import logging
import math
import statistics
import time
from datetime import datetime, timedelta, timezone

import apache_beam as beam
from apache_beam.coders import PickleCoder
from apache_beam.io.gcp.bigquery_tools import RetryStrategy
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions, StandardOptions
from apache_beam.transforms import trigger
from apache_beam.transforms.userstate import ReadModifyWriteStateSpec
from apache_beam.transforms.window import GlobalWindows

CAMPOS_VELA = ["open", "high", "low", "close", "trade_count",
               "volume_btc", "volume_usdt", "taker_buy_volume_usdt", "sum_price_qty"]
SOMAS = ["trade_count", "volume_btc", "volume_usdt", "taker_buy_volume_usdt", "sum_price_qty"]
MINUTOS_POR_HORA = 60

# Ordem EXATA das features no treino (contrato da API e do endpoint, ver api/main.py).
FEATURES = [
    "return_1h", "return_4h", "return_8h", "volatility_24h", "volume_ratio_24h", "trade_count",
    "order_flow_ratio", "candle_range", "candle_body", "hour_of_day", "day_of_week", "hour_sin", "hour_cos",
]
HORAS_JANELA = 25       # a hora atual + 24 anteriores (a volatilidade usa 24 retornos de 1 h)
HORAS_NO_ESTADO = 48    # quantas horas o estado guarda; as que chegaram há mais tempo saem primeiro
FORMATO_HORA = "%Y-%m-%d %H:%M:%S UTC"


def agora_utc():
    return datetime.now(timezone.utc).strftime(FORMATO_HORA)


def iso_para_bq(texto):
    """'2026-06-27T08:05:00Z' -> '2026-06-27 08:05:00 UTC' (formato aceito pelo BigQuery)."""
    return texto.replace("T", " ").replace("Z", "") + " UTC"


# ---------- Bronze ----------

def mensagem_para_bronze(mensagem):
    vela = json.loads(mensagem.data.decode("utf-8"))
    linha = {"minute": iso_para_bq(vela["minute"])}
    linha.update({campo: vela[campo] for campo in CAMPOS_VELA})
    linha["message_id"] = getattr(mensagem, "message_id", None)
    linha["recebido_em"] = agora_utc()
    return linha


# ---------- Silver ----------

def juntar(a, b):
    """Junta duas velas parciais (ou acumuladores) numa só, respeitando a ordem no tempo."""
    if a is None:
        return b
    if b is None:
        return a
    primeira = a if a["primeiro_minuto"] <= b["primeiro_minuto"] else b
    ultima = a if a["ultimo_minuto"] >= b["ultimo_minuto"] else b
    resultado = {
        "primeiro_minuto": primeira["primeiro_minuto"], "open": primeira["open"],
        "ultimo_minuto": ultima["ultimo_minuto"], "close": ultima["close"],
        "high": max(a["high"], b["high"]), "low": min(a["low"], b["low"]),
        "n_minutos": a["n_minutos"] + b["n_minutos"],
    }
    for campo in SOMAS:
        resultado[campo] = a[campo] + b[campo]
    return resultado


def vela_minuto_para_parcial(vela):
    parcial = {
        "primeiro_minuto": vela["minute"], "open": vela["open"],
        "ultimo_minuto": vela["minute"], "close": vela["close"],
        "high": vela["high"], "low": vela["low"], "n_minutos": 1,
    }
    for campo in SOMAS:
        parcial[campo] = vela[campo]
    return parcial


class MontarVelaHora(beam.CombineFn):
    """Junta as velas de 1 minuto de uma hora na vela de 1 hora."""

    def create_accumulator(self):
        return None

    def add_input(self, acumulador, vela):
        return juntar(acumulador, vela_minuto_para_parcial(vela))

    def merge_accumulators(self, acumuladores):
        resultado = None
        for acumulador in acumuladores:
            resultado = juntar(resultado, acumulador)
        return resultado

    def extract_output(self, acumulador):
        return acumulador


def vela_hora_para_silver(chave_e_vela):
    chave, vela = chave_e_vela          # chave = '2026-06-27T08'
    if vela is None:                    # painel vazio do gatilho: nada a gravar
        return
    compra, total = vela["taker_buy_volume_usdt"], vela["volume_usdt"]
    yield {
        "hour": chave.replace("T", " ") + ":00:00 UTC",
        "open": vela["open"], "high": vela["high"], "low": vela["low"], "close": vela["close"],
        "trade_count": vela["trade_count"],
        "volume_btc": vela["volume_btc"], "volume_usdt": total,
        "taker_buy_volume_usdt": compra,
        "taker_sell_volume_usdt": total - compra,
        "order_flow_imbalance_usdt": 2 * compra - total,
        "vwap": vela["sum_price_qty"] / vela["volume_btc"] if vela["volume_btc"] else None,
        "n_minutos": vela["n_minutos"],
        "processado_em": agora_utc(),
    }


def velas_de_1_hora(velas_1m, espera_hora):
    """Transformação central da Silver, separada da leitura e da escrita para poder ser testada."""
    return (
        velas_1m
        | "Chave = hora da vela" >> beam.Map(lambda vela: (vela["minute"][:13], vela))
        | "Gatilho: 60 minutos ou espera" >> beam.WindowInto(
            GlobalWindows(),
            trigger=trigger.Repeatedly(trigger.AfterAny(
                trigger.AfterCount(MINUTOS_POR_HORA),
                trigger.AfterProcessingTime(espera_hora),
            )),
            accumulation_mode=trigger.AccumulationMode.DISCARDING,
        )
        | "Montar vela da hora" >> beam.CombinePerKey(MontarVelaHora())
        | "Formatar linha Silver" >> beam.FlatMap(vela_hora_para_silver)
    )


# ---------- Previsão (Trabalho Final) ----------

def hora_anterior(hora, n):
    """'2026-06-26 14:00:00 UTC', 3 -> '2026-06-26 11:00:00 UTC'."""
    dt = datetime.strptime(hora, FORMATO_HORA).replace(tzinfo=timezone.utc)
    return (dt - timedelta(hours=n)).strftime(FORMATO_HORA)


def dividir(a, b):
    """SAFE_DIVIDE do BigQuery: divisão por zero vira None."""
    return a / b if b else None


def calcular_features(hora, velas):
    """As 13 features de `hora`, com as mesmas fórmulas da btc_trades_gold e da view btc_stream_gold.

    `velas` é um dict hora -> vela de 1 h. Precisa da própria hora e das 24 anteriores, seguidas.
    Devolve (features, horas_faltando): features é None se faltar alguma hora da janela.
    """
    janela = [hora_anterior(hora, k) for k in range(HORAS_JANELA)]   # k = 0 é a hora atual
    faltando = sum(1 for h in janela if h not in velas)
    if faltando:
        return None, faltando
    v = [velas[h] for h in janela]
    fecha = [x["close"] for x in v]

    def retorno(k_recente, k_antiga):          # LN(close / LAG(close, n))
        return math.log(fecha[k_recente] / fecha[k_antiga])

    retornos_1h = [retorno(k, k + 1) for k in range(24)]          # da hora atual até 23 h atrás
    atual = v[0]
    dt = datetime.strptime(hora, FORMATO_HORA)
    features = {
        "return_1h": retornos_1h[0],
        "return_4h": retorno(0, 4),
        "return_8h": retorno(0, 8),
        "volatility_24h": statistics.stdev(retornos_1h),             # STDDEV_SAMP, 24 linhas
        "volume_ratio_24h": dividir(atual["volume_usdt"],
                                    statistics.fmean(x["volume_usdt"] for x in v[:24])),  # AVG, 24 linhas
        "trade_count": atual["trade_count"],
        "order_flow_ratio": dividir(atual["order_flow_imbalance_usdt"], atual["volume_usdt"]),
        "candle_range": dividir(atual["high"] - atual["low"], atual["close"]),
        "candle_body": dividir(atual["close"] - atual["open"], atual["open"]),
        "hour_of_day": dt.hour,
        "day_of_week": dt.isoweekday() % 7 + 1,                      # DAYOFWEEK: domingo = 1
        "hour_sin": math.sin(2 * math.pi * dt.hour / 24),
        "hour_cos": math.cos(2 * math.pi * dt.hour / 24),
    }
    return features, 0


def evento_da_hora(vela, velas):
    """Monta o evento de previsão de uma vela de 1 hora: vela + features + status."""
    evento = {campo: vela[campo] for campo in
              ("hour", "open", "high", "low", "close", "trade_count", "volume_usdt", "n_minutos")}
    evento.update({f: None for f in FEATURES if f != "trade_count"})
    evento.update(status=None, previsao=None, significado=None, erro=None, tentativas=0, latencia_ms=None)

    if vela["n_minutos"] != MINUTOS_POR_HORA:
        evento.update(status="hora_incompleta", erro=f"{vela['n_minutos']} de 60 minutos")
        return evento
    features, faltando = calcular_features(vela["hour"], velas)
    if features is None:
        evento.update(status="sem_historico", erro=f"faltam {faltando} das 25 horas da janela")
        return evento
    if not all(valor is not None and math.isfinite(valor) for valor in features.values()):
        evento.update(status="features_invalidas", erro="feature nula ou infinita (divisão por zero)")
        return evento
    evento.update(features)
    evento["status"] = "pronta"
    return evento


class CalcularFeatures(beam.DoFn):
    """Guarda as últimas horas no estado do Dataflow e monta o evento com as features de cada hora.

    Entrada com chave única ('BTCUSDT', vela): todas as horas passam pelo mesmo estado.
    A mesma hora chegando de novo (replay repetido) substitui a versão anterior.
    """
    VELAS = ReadModifyWriteStateSpec("velas_1h", PickleCoder())

    def process(self, chave_e_vela, estado=beam.DoFn.StateParam(VELAS)):
        _, vela = chave_e_vela
        velas = estado.read() or {}
        velas.pop(vela["hour"], None)
        velas[vela["hour"]] = vela
        while len(velas) > HORAS_NO_ESTADO:
            velas.pop(next(iter(velas)))         # sai a hora que chegou há mais tempo
        estado.write(velas)
        yield evento_da_hora(vela, velas)


def token_de_identidade(audiencia):
    """Token do Google para chamar um serviço privado do Cloud Run.

    No worker do Dataflow vem do servidor de metadados (conta de serviço sa-dataflow).
    """
    import google.auth.transport.requests
    import google.oauth2.id_token
    return google.oauth2.id_token.fetch_id_token(google.auth.transport.requests.Request(), audiencia)


def postar_com_requests(sessao, url, corpo, token, timeout):
    """Uma chamada HTTP. Devolve (status_code, json ou texto)."""
    resposta = sessao.post(url, json=corpo, headers={"Authorization": f"Bearer {token}"}, timeout=timeout)
    try:
        return resposta.status_code, resposta.json()
    except ValueError:
        return resposta.status_code, resposta.text


class ClassificarNaApi(beam.DoFn):
    """Chama a API REST no Cloud Run para cada evento pronto e anexa a previsão ao evento.

    Tratamento de erros:
      - timeout por chamada e até `tentativas` tentativas, com espera de 1 s, 2 s, 4 s...;
      - 5xx, 429 e falhas de rede: tenta de novo; 400/404/422: erro do pedido, não repete;
      - 401/403: renova o token e tenta de novo;
      - esgotadas as tentativas, o evento sai com status 'erro_api' e a mensagem do erro.
    A sessão HTTP é criada uma vez por worker (reaproveita a conexão) e o token fica em cache.
    """

    def __init__(self, api_url, timeout=20.0, tentativas=3, espera_inicial=1.0,
                 postar=None, obter_token=None):
        self.api_url = api_url.rstrip("/")
        self.timeout = timeout
        self.tentativas = tentativas
        self.espera_inicial = espera_inicial
        self._postar = postar                     # injetáveis nos testes
        self._obter_token = obter_token
        self.chamadas_ok = Metrics.counter("api", "chamadas_ok")
        self.chamadas_erro = Metrics.counter("api", "chamadas_com_erro")
        self.novas_tentativas = Metrics.counter("api", "novas_tentativas")
        self.latencia = Metrics.distribution("api", "latencia_ms")

    def setup(self):
        import requests
        self._sessao = requests.Session()
        self._token, self._token_expira_em = None, 0.0

    def _token_valido(self):
        if self._token is None or time.time() >= self._token_expira_em:
            obter = self._obter_token or token_de_identidade
            self._token = obter(self.api_url)
            self._token_expira_em = time.time() + 45 * 60   # o token do Google vale 1 h
        return self._token

    def _postar_uma_vez(self, url, corpo):
        if self._postar is not None:
            return self._postar(url, corpo, self._token_valido(), self.timeout)
        return postar_com_requests(self._sessao, url, corpo, self._token_valido(), self.timeout)

    def process(self, evento):
        if evento["status"] != "pronta":
            yield evento
            return
        corpo = {"features": {f: float(evento[f]) for f in FEATURES}}
        url = f"{self.api_url}/prever/features"
        inicio = time.monotonic()
        erro = None
        for tentativa in range(1, self.tentativas + 1):
            if tentativa > 1:
                self.novas_tentativas.inc()
                time.sleep(self.espera_inicial * 2 ** (tentativa - 2))
            try:
                status_http, resposta = self._postar_uma_vez(url, corpo)
            except Exception as exc:              # rede, timeout, DNS, token
                erro = f"{type(exc).__name__}: {exc}"
                continue
            if status_http == 200:
                latencia = round((time.monotonic() - inicio) * 1000)
                evento.update(status="ok", previsao=int(resposta["previsao"]),
                              significado=resposta.get("significado"),
                              tentativas=tentativa, latencia_ms=latencia)
                self.chamadas_ok.inc()
                self.latencia.update(latencia)
                yield evento
                return
            erro = f"HTTP {status_http}: {str(resposta)[:300]}"
            if status_http in (401, 403):
                self._token = None               # renova o token na próxima tentativa
            elif status_http in (400, 404, 422):
                break                            # o pedido está errado: repetir não adianta
        evento.update(status="erro_api", erro=erro[:500] if erro else None, tentativas=tentativa,
                      latencia_ms=round((time.monotonic() - inicio) * 1000))
        self.chamadas_erro.inc()
        logging.warning("previsão falhou para %s: %s", evento["hour"], erro)
        yield evento


def eventos_com_features(silver):
    """Da vela de 1 h ao evento com as 13 features (ou com o motivo de não ter)."""
    return (
        silver
        | "Chave única (estado)" >> beam.Map(lambda vela: ("BTCUSDT", vela))
        | "Calcular features (estado de 25 h)" >> beam.ParDo(CalcularFeatures())
    )


def previsao_para_bigquery(evento):
    linha = dict(evento)
    linha["processado_em"] = agora_utc()
    return linha


# ---------- Escrita ----------

def gravar(linhas, tabela, nome):
    """Insere no BigQuery por streaming. Linhas rejeitadas (erro de schema, por exemplo)
    não travam o pipeline: vão para o log com o motivo e para o contador linhas_rejeitadas."""
    resultado = linhas | f"Gravar {nome}" >> beam.io.WriteToBigQuery(
        tabela,
        create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
        insert_retry_strategy=RetryStrategy.RETRY_ON_TRANSIENT_ERROR,
    )
    rejeitadas = Metrics.counter("bigquery", f"linhas_rejeitadas_{nome.lower()}")

    def registrar(falha):
        rejeitadas.inc()
        logging.error("linha rejeitada em %s: %s", nome, falha)

    _ = resultado.failed_rows_with_errors | f"Log rejeitadas {nome}" >> beam.Map(registrar)


def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--subscription", required=True, help="projects/<projeto>/subscriptions/<assinatura>")
    parser.add_argument("--tabela_bronze", required=True, help="<projeto>:<dataset>.<tabela>")
    parser.add_argument("--tabela_silver", required=True, help="<projeto>:<dataset>.<tabela>")
    parser.add_argument("--tabela_previsoes", default="", help="<projeto>:<dataset>.<tabela> (Trabalho Final)")
    parser.add_argument("--api_url", default="", help="URL da API no Cloud Run; vazio desliga o ramo de previsão")
    parser.add_argument("--api_timeout", type=float, default=20.0, help="segundos por chamada")
    parser.add_argument("--api_tentativas", type=int, default=3)
    parser.add_argument("--espera_hora", type=int, default=120,
                        help="segundos de espera para emitir uma hora incompleta")
    args, beam_args = parser.parse_known_args(argv)
    if args.api_url and not args.tabela_previsoes:
        parser.error("--api_url exige --tabela_previsoes")

    options = PipelineOptions(beam_args)
    options.view_as(StandardOptions).streaming = True
    options.view_as(SetupOptions).save_main_session = True

    p = beam.Pipeline(options=options)
    mensagens = p | "Ler Pub/Sub" >> beam.io.ReadFromPubSub(subscription=args.subscription, with_attributes=True)

    bronze = mensagens | "Mensagem para Bronze" >> beam.Map(mensagem_para_bronze)
    gravar(bronze, args.tabela_bronze, "Bronze")

    velas_1m = mensagens | "JSON para dict" >> beam.Map(lambda m: json.loads(m.data.decode("utf-8")))
    silver = velas_de_1_hora(velas_1m, args.espera_hora)
    gravar(silver, args.tabela_silver, "Silver")

    if args.api_url:
        previsoes = (
            eventos_com_features(silver)
            | "Classificar na API (Cloud Run)" >> beam.ParDo(
                ClassificarNaApi(args.api_url, timeout=args.api_timeout, tentativas=args.api_tentativas))
            | "Formatar linha Previsão" >> beam.Map(previsao_para_bigquery)
        )
        gravar(previsoes, args.tabela_previsoes, "Previsoes")

    p.run()  # em streaming no Dataflow, o job segue rodando na nuvem depois deste comando


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
