"""Ingestão das velas da Binance: leitura e validação (comum/binance.py) e a DAG btc_ingestao_binance.

Sem rede: os zips são montados aqui, no mesmo formato do data.binance.vision.
"""

import hashlib
import io
import json
import zipfile
from datetime import date, datetime, timedelta, timezone

import pytest
from conftest import carregar_dag, rodar

from comum import binance, gcp

DIA = date(2026, 11, 28)


def zip_do_dia(dia=DIA, minutos=1440, cabecalho=True, microssegundos=False, ajuste=None):
    """Zip + texto do .CHECKSUM de um dia de velas; `ajuste(i, campos)` estraga linhas de propósito."""
    meia_noite = datetime(dia.year, dia.month, dia.day, tzinfo=timezone.utc)
    linhas = [",".join(binance.COLUNAS)] if cabecalho else []
    for i in range(minutos):
        abertura = int((meia_noite + timedelta(minutes=i)).timestamp() * 1000)
        if microssegundos:
            abertura *= 1000
        preco = 90_000.0 + i
        campos = [abertura, preco, preco + 5, preco - 5, preco + 1, 2.5, abertura + 59_999,
                  2.5 * preco, 100 + i, 1.0, 1.0 * preco, 0]
        if ajuste:
            ajuste(i, campos)
        linhas.append(",".join(str(c) for c in campos))
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as arquivo:
        arquivo.writestr(f"BTCUSDT-1m-{dia}.csv", "\n".join(linhas) + "\n")
    conteudo = buffer.getvalue()
    return conteudo, f"{hashlib.sha256(conteudo).hexdigest()}  BTCUSDT-1m-{dia}.zip\n"


# ---------- comum/binance.py ----------

def test_url_do_dia():
    assert binance.url_do_dia(date(2026, 11, 30)) == (
        "https://data.binance.vision/data/futures/um/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2026-11-30.zip")


def test_le_o_dia_no_formato_da_fita():
    velas = binance.ler_velas(zip_do_dia()[0], DIA)
    assert len(velas) == 1440
    assert velas[0]["minute"] == "2026-11-28 00:00:00 UTC" and velas[-1]["minute"] == "2026-11-28 23:59:00 UTC"
    assert list(velas[0]) == [nome for nome, _ in binance.ESQUEMA_BQ]          # mesmas colunas da btc_klines_1m
    assert velas[1] == {"minute": "2026-11-28 00:01:00 UTC", "open": 90001.0, "high": 90006.0, "low": 89996.0,
                        "close": 90002.0, "trade_count": 101, "volume_btc": 2.5, "volume_usdt": 225002.5,
                        "taker_buy_volume_usdt": 90001.0, "sum_price_qty": 225002.5}


def test_sem_cabecalho_e_em_microssegundos_da_o_mesmo_resultado():
    referencia = binance.ler_velas(zip_do_dia()[0], DIA)
    assert binance.ler_velas(zip_do_dia(cabecalho=False, microssegundos=True)[0], DIA) == referencia


def test_baixar_repete_erro_transitorio_e_desiste_de_erro_do_pedido(monkeypatch):
    import requests

    class Resposta:
        def __init__(self, status, conteudo=b""):
            self.status_code, self.content, self.text = status, conteudo, ""

    roteiro = []

    def get(url, timeout):
        item = roteiro.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(binance.time, "sleep", lambda s: None)

    roteiro[:] = [requests.ConnectionError("caiu"), Resposta(429), Resposta(503), Resposta(200, b"zip")]
    assert binance.baixar("u") == b"zip" and roteiro == []
    roteiro[:] = [Resposta(403), Resposta(200, b"nunca")]
    with pytest.raises(RuntimeError, match="1 tentativa"):
        binance.baixar("u")
    roteiro[:] = [Resposta(404)]
    with pytest.raises(binance.ArquivoNaoPublicado):
        binance.baixar("u")
    roteiro[:] = [Resposta(500)] * 4
    with pytest.raises(RuntimeError, match="4 tentativa"):
        binance.baixar("u")


def test_checksum():
    conteudo, checksum = zip_do_dia()
    assert binance.conferir_checksum(conteudo, checksum) == hashlib.sha256(conteudo).hexdigest()
    with pytest.raises(ValueError, match="checksum não confere"):
        binance.conferir_checksum(conteudo + b"x", checksum)
    with pytest.raises(ValueError, match="vazio"):
        binance.conferir_checksum(conteudo, "")


def test_recusa_minuto_repetido_e_ohlc_incoerente():
    def estragar(i, campos):
        if i == 1:
            campos[0] -= 60_000                  # repete o minuto 00:00
        if i == 10:
            campos[2] = campos[4] - 1            # máxima abaixo do fechamento
    with pytest.raises(ValueError) as erro:
        binance.ler_velas(zip_do_dia(ajuste=estragar)[0], DIA)
    assert "1 minuto(s) repetido(s)" in str(erro.value) and "OHLC incoerente" in str(erro.value)


def test_recusa_velas_de_outro_dia():
    with pytest.raises(ValueError, match="fora do dia"):
        binance.ler_velas(zip_do_dia()[0], DIA + timedelta(days=1))


def test_ndjson():
    texto = binance.para_ndjson(binance.ler_velas(zip_do_dia(minutos=2)[0], DIA))
    linhas = texto.splitlines()
    assert len(linhas) == 2 and json.loads(linhas[1])["minute"] == "2026-11-28 00:01:00 UTC"


# ---------- DAG btc_ingestao_binance com Binance, GCS e BigQuery falsos ----------

class Ambiente:
    def __init__(self, publicados, ultimo_dia):
        self.publicados = publicados              # dia -> (zip, checksum)
        self.ultimo_dia = ultimo_dia
        self.gcs, self.cargas, self.saude = {}, [], []

    def instalar(self, monkeypatch):
        monkeypatch.setattr(binance, "baixar", self.baixar)
        monkeypatch.setattr(gcp, "consultar", lambda sql, parametros=None: [{"ultimo": self.ultimo_dia}])
        monkeypatch.setattr(gcp, "gravar_no_gcs", self.gravar_no_gcs)
        monkeypatch.setattr(gcp, "carregar_json", self.carregar_json)
        monkeypatch.setattr(gcp, "registrar_saude", self.saude.extend)
        return self

    def baixar(self, url, timeout=60.0):
        dia = url.rsplit("/", 1)[-1].removeprefix("BTCUSDT-1m-")[:10]
        if dia not in self.publicados:
            raise binance.ArquivoNaoPublicado(url)
        conteudo, checksum = self.publicados[dia]
        return checksum.encode() if url.endswith(".CHECKSUM") else conteudo

    def gravar_no_gcs(self, caminho, texto):
        self.gcs[caminho] = texto
        return f"gs://bucket-teste/{caminho}"

    def carregar_json(self, uris, tabela, esquema):
        self.cargas.append((uris, tabela, esquema))
        return sum(self.gcs[uri.removeprefix("gs://bucket-teste/")].count("\n") for uri in uris)


def publicados(*dias, minutos=1440):
    return {dia.isoformat(): zip_do_dia(dia, minutos=minutos) for dia in dias}


def test_ingestao_completa_os_dias_que_faltam(monkeypatch, bq):
    # fita até 27/11; a Binance já publicou 28 e 29, ainda não o 30 (que fica pulado, sem erro)
    amb = Ambiente(publicados(date(2026, 11, 28), date(2026, 11, 29), minutos=1439),
                   ultimo_dia=date(2026, 11, 27)).instalar(monkeypatch)
    estados = rodar(carregar_dag("btc_ingestao_binance"), fim="2026-11-30")
    assert estados["baixar_dia[0]"] == estados["baixar_dia[1]"] == "success"
    assert estados["baixar_dia[2]"] == "skipped"
    for tarefa in ("carregar_staging", "atualizar_velas", "conferir_velas", "resumo"):
        assert estados[tarefa] == "success", estados

    uris, tabela, esquema = amb.cargas[0]
    assert uris == ["gs://bucket-teste/binance/klines_1m/BTCUSDT-1m-2026-11-28.json",
                    "gs://bucket-teste/binance/klines_1m/BTCUSDT-1m-2026-11-29.json"]
    assert tabela == "proj-teste.btc.staging_klines_1m" and esquema == binance.ESQUEMA_BQ
    sql = dict(bq)
    assert "BEGIN TRANSACTION" in sql["atualizar_velas"] and "periodo_sem_dia_faltando" in sql["conferir_velas"]
    resumo = amb.saude[-1]
    assert resumo["componente"] == "ingestao" and "'dias': 2" in resumo["detalhe"]
    assert "'2026-11-28': 1439" in resumo["detalhe"]          # minuto faltando aparece no resumo


def test_ingestao_nao_carrega_nada_se_um_arquivo_vier_corrompido(monkeypatch, bq):
    arquivos = publicados(date(2026, 11, 28), date(2026, 11, 29))
    conteudo, _ = arquivos["2026-11-29"]
    arquivos["2026-11-29"] = (conteudo, "0" * 64 + "  BTCUSDT-1m-2026-11-29.zip")
    amb = Ambiente(arquivos, ultimo_dia=date(2026, 11, 27)).instalar(monkeypatch)
    estados = rodar(carregar_dag("btc_ingestao_binance"), fim="2026-11-29")
    assert estados["baixar_dia[1]"] == "failed"
    assert estados["carregar_staging"] == "upstream_failed"
    assert amb.cargas == [] and bq == []


def test_ingestao_sem_dias_novos_so_pula(monkeypatch, bq):
    amb = Ambiente({}, ultimo_dia=date(2026, 11, 30)).instalar(monkeypatch)
    estados = rodar(carregar_dag("btc_ingestao_binance"), fim="2026-11-30")
    assert estados["dias_pendentes"] == "success"
    assert set(estados.values()) <= {"success", "skipped"}, estados
    assert amb.cargas == [] and bq == []


def test_ingestao_respeita_o_limite_de_dias(monkeypatch, bq):
    amb = Ambiente({}, ultimo_dia=None).instalar(monkeypatch)
    estados = rodar(carregar_dag("btc_ingestao_binance"), inicio="2026-01-01", fim="2026-11-30")
    assert estados["dias_pendentes"] == "failed" and amb.cargas == []
