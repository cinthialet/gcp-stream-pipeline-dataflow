"""
crypto_streaming_dataflow-sliding.py

Gera um TEMPLATE do Dataflow (modo streaming) para processar preços de
criptomoedas em janelas DESLIZANTES (sliding) de 5 minutos usando Apache Beam.

DEMANDA DE NEGÓCIO ATENDIDA POR JANELA DESLIZANTE
-------------------------------------------------
O time de risco quer acompanhar "tendência recente" e volatilidade em
uma janela móvel de 5 minutos, recalculada a cada 1 minuto, para:

  1) Saber, a cada minuto, como foi o comportamento dos últimos 5 minutos
     de preço (não só do minuto isolado).
  2) Detectar períodos de ALTA volatilidade (desvio-padrão alto em relação
     ao preço médio da janela), para acionar alertas/sinais.

Perguntas de negócio que ESSA pipeline responde:

  - "Qual é a média/mínima/máxima do BTC nos últimos 5 minutos, recalculadas a cada minuto?"
  - "Qual é o desvio-padrão do preço (proxy de volatilidade) nos últimos 5 minutos?"
  - "Em quais janelas de 5 minutos a volatilidade passou de X% do preço médio?"
  - "Quantos ticks de preço caíram em cada janela de 5 minutos?"

Por que JANELA DESLIZANTE (SlidingWindows 5m, slide 1m)?

  - Porque o objetivo é acompanhar uma visão MOVEL ("últimos 5 minutos"),
    e não um fechamento discreto por minuto.
  - Cada evento pode participar de várias janelas (ex.: 5 janelas de 5m
    que se sobrepõem), o que captura melhor a tendência recente.

DESENHO DA PIPELINE (SLIDING 5m + JOIN)
---------------------------------------
1) Lê mensagens JSON de uma SUBSCRIPTION ligada ao tópico de entrada
   (ex.: crypto-prices-raw-teste).

2) Converte bytes -> dict (parse do JSON).

3) Extrai pares (symbol, price) de cada evento.

4) Aplica janelas DESLIZANTES (SlidingWindows):
     - tamanho da janela = 5 minutos (300s)
     - período (slide)   = 1 minuto (60s)

5) A partir da mesma PCollection windowed, cria DUAS ramificações:

   - Ramo A (estatísticas básicas 5m):
       * avg_price_5m, min_price_5m, max_price_5m, event_count_5m

   - Ramo B (volatilidade 5m):
       * stddev_price_5m (desvio-padrão)
       * vol_ratio_5m    = stddev_price_5m / avg_price_5m
       * is_high_volatility_5m = vol_ratio_5m > THRESHOLD (ex.: 0.5%)
       * event_count_vol_5m    = número de ticks NA JANELA apenas se
         is_high_volatility_5m for True (senão 0).
         => isso facilita contagem de "eventos em janelas de alta vol."

6) Usa CoGroupByKey para juntar as duas visões em UMA LINHA por
   símbolo + janela:

   {
     "symbol": "BTCUSDT",
     "window_start": "...",
     "window_end":   "...",
     "avg_price_5m": ...,
     "min_price_5m": ...,
     "max_price_5m": ...,
     "event_count_5m": ...,
     "stddev_price_5m": ...,
     "vol_ratio_5m": ...,
     "is_high_volatility_5m": true/false,
     "event_count_vol_5m": ... (n se alta vol, senão 0)
   }

7) Serializa em JSON (bytes) e publica no tópico Pub/Sub de saída
   (ex.: crypto-prices-aggregated-sliding).

Configuração via .env (exemplo):
--------------------------------
- GCP_PROJECT_ID
- GCP_REGION
- GCS_BUCKET
- DATAFLOW_STAGING_LOCATION
- DATAFLOW_TEMP_LOCATION
- DATAFLOW_TEMPLATE_LOCATION_SLIDING   <- ONDE o template será salvo no GCS
- PUBSUB_TOPIC_ENTRADA
- PUBSUB_TOPIC_SAIDA_SLIDING
- SUBSCRIPTION_ENTRADA_ID
"""

import os                       # para ler variáveis de ambiente
import json                     # para trabalhar com JSON
import statistics               # para média e desvio-padrão
import apache_beam as beam      # SDK do Apache Beam
from apache_beam import window  # para trabalhar com janelas
from apache_beam.options.pipeline_options import PipelineOptions  # opções da pipeline
from dotenv import load_dotenv  # para carregar o arquivo .env


# ==========================
# CARREGAR CONFIGURAÇÃO DO .env
# ==========================

# Lê o arquivo .env da raiz e joga as chaves/valores em os.environ[...]
load_dotenv()

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
REGION = os.environ["GCP_REGION"]
GCS_BUCKET = os.environ["GCS_BUCKET"]
DATAFLOW_STAGING_LOCATION = os.environ["DATAFLOW_STAGING_LOCATION"]
DATAFLOW_TEMP_LOCATION = os.environ["DATAFLOW_TEMP_LOCATION"]
DATAFLOW_TEMPLATE_LOCATION = os.environ["DATAFLOW_TEMPLATE_LOCATION_SLIDING"]
TOPIC_ENTRADA = os.environ["PUBSUB_TOPIC_ENTRADA"]
TOPIC_SAIDA = os.environ["PUBSUB_TOPIC_SAIDA_SLIDING"]
SUBSCRIPTION_ENTRADA_ID = os.environ["SUBSCRIPTION_ENTRADA_ID_SLIDING"]
PATH_SUBSCRIPTION_ENTRADA = f"projects/{PROJECT_ID}/subscriptions/{SUBSCRIPTION_ENTRADA_ID}"
PATH_TOPIC_SAIDA = f"projects/{PROJECT_ID}/topics/{TOPIC_SAIDA}"


# ==========================
# FUNÇÃO AUXILIAR: PARSE DO JSON
# ==========================

def parse_json(message_bytes: bytes) -> dict:
    """
    Converte a mensagem bruta vinda do Pub/Sub (em bytes) em dict Python.

    - Pub/Sub entrega o payload como bytes.
    - A Cloud Function publica JSON em UTF-8.
    - Aqui fazemos:
        bytes -> string UTF-8 -> dict (via json.loads)
    """
    # Converte bytes para string (texto) usando UTF-8
    message_str = message_bytes.decode("utf-8")

    # Converte string JSON para dict Python
    data = json.loads(message_str)

    # Devolve o dict para as próximas transforms do Beam
    return data


# ==========================
# DoFn A: ESTATÍSTICAS BÁSICAS POR SÍMBOLO/JANELA (5 MIN SLIDING)
# ==========================

class SymbolBasicStats5m(beam.DoFn):
    """
    Calcula estatísticas básicas por símbolo dentro de uma janela DESLIZANTE
    de 5 minutos.

    Entrada:
      element = (symbol, iterable_de_prices)
      window  = janela Beam (WindowParam, injetado automaticamente).

    Saída:
      (symbol, dict_de_métricas_5m)
      Exemplo:
        (
          "BTCUSDT",
          {
            "window_start": "...",
            "window_end":   "...",
            "avg_price_5m": ...,
            "min_price_5m": ...,
            "max_price_5m": ...,
            "event_count_5m": 12
          }
        )

    Campos:
      - window_start: início da janela de 5 minutos (UTC, formato RFC3339).
      - window_end:   fim da janela de 5 minutos (UTC).
      - avg_price_5m: média simples de todos os preços na janela.
      - min_price_5m: menor preço na janela.
      - max_price_5m: maior preço na janela.
      - event_count_5m: quantidade TOTAL de eventos (ticks) na janela.
    """

    def process(self, element, window=beam.DoFn.WindowParam):
        # Desempacota: symbol = chave, prices_iter = iterável com todos os preços da janela
        symbol, prices_iter = element

        # Converte o iterável em lista para poder usar statistics / min / max
        prices = list(prices_iter)

        # Se não houver preços, não emite nada
        if not prices:
            return

        # Média simples usando módulo statistics (stdlib)
        avg_price_5m = statistics.mean(prices)

        # Mínimo e máximo na janela
        min_price_5m = min(prices)
        max_price_5m = max(prices)

        # Contagem total de eventos nesta janela de 5 minutos
        event_count_5m = len(prices)

        # Início e fim da janela em RFC3339 (amigável para BigQuery / logs)
        window_start = window.start.to_rfc3339()
        window_end = window.end.to_rfc3339()

        stats = {
            "window_start": window_start,
            "window_end": window_end,
            "avg_price_5m": avg_price_5m,
            "min_price_5m": min_price_5m,
            "max_price_5m": max_price_5m,
            "event_count_5m": event_count_5m,
        }

        # Retorna (symbol, stats) para depois podermos fazer CoGroupByKey
        yield (symbol, stats)


# ==========================
# DoFn B: VOLATILIDADE / DESVIO-PADRÃO POR SÍMBOLO/JANELA (5 MIN)
# ==========================

class SymbolVolatility5m(beam.DoFn):
    """
    Calcula volatilidade (desvio-padrão) em janelas de 5 minutos
    e marca se a janela é "alta volatilidade".

    Regra de negócio de exemplo:
      - stddev_price_5m = desvio-padrão populacional dos preços na janela.
      - vol_ratio_5m    = stddev_price_5m / avg_price_5m   (se avg > 0)
      - is_high_volatility_5m = vol_ratio_5m > THRESHOLD_PCT (ex.: 0.5%)
      - event_count_vol_5m:
            * se is_high_volatility_5m == True  -> n (número de eventos na janela)
            * se is_high_volatility_5m == False -> 0

    Isso permite, por exemplo, somar event_count_vol_5m ao longo do tempo
    para ver "quantos ticks caíram em janelas de alta volatilidade".
    """

    # Limite de "alta volatilidade" em percentual (0.5% por padrão)
    THRESHOLD_PCT = 0.005

    def process(self, element, window=beam.DoFn.WindowParam):
        # Desempacota: símbolo e iterável de preços
        symbol, prices_iter = element

        # Converte para lista
        prices = list(prices_iter)

        # Se não houver dados suficientes, não calcula volatilidade
        if not prices:
            return

        # Número de eventos na janela
        n = len(prices)

        # Média simples na janela (usa statistics para ficar claro)
        avg_price_5m = statistics.mean(prices)

        # Desvio-padrão populacional:
        #  - pstdev = population std dev (divide por n)
        #  - se só tiver 1 ponto, definimos stddev 0.0
        if n > 1:
            stddev_price_5m = statistics.pstdev(prices)
        else:
            stddev_price_5m = 0.0

        # Relação desvio-padrão / média (proxy de volatilidade relativa)
        vol_ratio_5m = (stddev_price_5m / avg_price_5m) if avg_price_5m > 0 else 0.0

        # Regra de negócio: marca janelas de alta volatilidade
        is_high_volatility_5m = vol_ratio_5m > self.THRESHOLD_PCT

        # Contagem de eventos "em janelas de alta volatilidade":
        #  - se a janela for de alta vol, conta todos os eventos (n)
        #  - se não for, conta 0 (facilita queries de soma)
        event_count_vol_5m = n if is_high_volatility_5m else 0

        # Início e fim da janela (RFC3339)
        window_start = window.start.to_rfc3339()
        window_end = window.end.to_rfc3339()

        vol_metrics = {
            "window_start": window_start,
            "window_end": window_end,
            "stddev_price_5m": stddev_price_5m,
            "vol_ratio_5m": vol_ratio_5m,
            "is_high_volatility_5m": is_high_volatility_5m,
            "event_count_vol_5m": event_count_vol_5m,
        }

        # Retorna (symbol, vol_metrics) para CoGroupByKey
        yield (symbol, vol_metrics)


# ==========================
# FUNÇÃO AUXILIAR: MERGE DAS DUAS VISÕES APÓS CoGroupByKey
# ==========================

def merge_basic_and_vol(element: tuple) -> bytes:
    """
    Recebe o resultado do CoGroupByKey:

      element = (symbol, {"basic": [dict...], "vol": [dict...]})

    e devolve UM ÚNICO JSON em bytes por símbolo+janela, juntando:

      - estatísticas básicas (avg/min/max/event_count_5m)
      - volatilidade (stddev_price_5m, vol_ratio_5m, is_high_volatility_5m,
                     event_count_vol_5m)

    Exemplo de entrada:
      (
        "BTCUSDT",
        {
          "basic": [
            {
              "window_start": "...",
              "window_end":   "...",
              "avg_price_5m": ...,
              "min_price_5m": ...,
              "max_price_5m": ...,
              "event_count_5m": 12
            }
          ],
          "vol": [
            {
              "window_start": "...",
              "window_end":   "...",
              "stddev_price_5m": ...,
              "vol_ratio_5m":  ...,
              "is_high_volatility_5m": True/False,
              "event_count_vol_5m": 12 ou 0
            }
          ]
        }
      )

    Campos de saída (por mensagem JSON):
      - symbol: símbolo da cripto (BTCUSDT / ETHUSDT / BNBUSDT etc.).
      - window_start, window_end: limites da janela de 5 minutos (UTC).
      - avg_price_5m: média de preços na janela.
      - min_price_5m, max_price_5m: mínimo/máximo na janela.
      - event_count_5m: número total de ticks na janela.
      - stddev_price_5m: desvio-padrão dos preços na janela.
      - vol_ratio_5m: stddev_price_5m / avg_price_5m (proxy de vol).
      - is_high_volatility_5m: True se vol_ratio_5m > THRESHOLD_PCT.
      - event_count_vol_5m:
          * n se is_high_volatility_5m == True,
          * 0 se is_high_volatility_5m == False.
    """
    symbol, grouped = element

    # Listas vindas do CoGroupByKey
    basic_list = grouped.get("basic", [])
    vol_list = grouped.get("vol", [])

    # Pega o primeiro elemento de cada lista (esperado 1 por janela)
    basic = basic_list[0] if basic_list else {}
    vol = vol_list[0] if vol_list else {}

    # window_start/window_end devem ser iguais nas duas visões;
    # pega de basic ou vol (o que estiver preenchido).
    window_start = basic.get("window_start") or vol.get("window_start")
    window_end = basic.get("window_end") or vol.get("window_end")

    merged = {
        "symbol": symbol,
        "window_start": window_start,
        "window_end": window_end,
        # métricas básicas 5m
        "avg_price_5m": basic.get("avg_price_5m"),
        "min_price_5m": basic.get("min_price_5m"),
        "max_price_5m": basic.get("max_price_5m"),
        "event_count_5m": basic.get("event_count_5m"),
        # métricas de volatilidade 5m
        "stddev_price_5m": vol.get("stddev_price_5m"),
        "vol_ratio_5m": vol.get("vol_ratio_5m"),
        "is_high_volatility_5m": vol.get("is_high_volatility_5m"),
        "event_count_vol_5m": vol.get("event_count_vol_5m"),
    }

    # Serializa para JSON e converte para bytes (formato exigido pelo WriteToPubSub)
    json_str = json.dumps(merged)
    return json_str.encode("utf-8")


# ==========================
# DEFINIÇÃO DA PIPELINE E GERAÇÃO DO TEMPLATE
# ==========================

if __name__ == "__main__":
    """
    Monta as opções da pipeline para o Dataflow, lê preços de criptomoedas
    do Pub/Sub em modo streaming, agrega em janelas DESLIZANTES de 5 minutos
    (slide de 1 minuto) por símbolo, calcula:

      - estatísticas básicas (avg/min/max/event_count_5m)
      - volatilidade (stddev_price_5m, vol_ratio_5m, is_high_volatility_5m,
                     event_count_vol_5m)

    junta tudo com CoGroupByKey e grava um único JSON por símbolo+janela
    em outro tópico, gerando um TEMPLATE no GCS.
    """
    # Opções do DataflowRunner (geração de TEMPLATE, não criação do job ainda)
    pipeline_options_dict = {
        "project": PROJECT_ID,
        "runner": "DataflowRunner",
        "region": REGION,
        "staging_location": DATAFLOW_STAGING_LOCATION,
        "temp_location": DATAFLOW_TEMP_LOCATION,
        "streaming": True,          # Pipeline de streaming
        "save_main_session": True,  # Garante que as defs do módulo vão para os workers
        "template_location": DATAFLOW_TEMPLATE_LOCATION,  # Template será salvo aqui
        # Diz pro Dataflow instalar esses pacotes no worker; precisa conter "python-dotenv"
        "requirements_file": "requirements.txt",
    }

    # Converte o dict em PipelineOptions
    pipeline_options = PipelineOptions.from_dictionary(pipeline_options_dict)

    # Define a pipeline (gera TEMPLATE ao finalizar o with)
    with beam.Pipeline(options=pipeline_options) as pipeline:
        # 1) Ler mensagens brutas (bytes) da subscription do Pub/Sub
        raw_events = (
            pipeline
            | "ReadFromPubSub"
            >> beam.io.ReadFromPubSub(subscription=PATH_SUBSCRIPTION_ENTRADA)
        )

        # 2) Converter bytes -> dict (JSON)
        parsed = raw_events | "ParseJSON" >> beam.Map(parse_json)

        # 3) Extrair (symbol, price) de cada mensagem
        #    {"symbol": "BTCUSDT", "price": 89319.38, ...}
        #        -> ("BTCUSDT", 89319.38)
        symbol_price = parsed | "ToSymbolPriceKV" >> beam.Map(
            lambda d: (d["symbol"], float(d["price"]))
        )

        # 4) Aplicar janela DESLIZANTE (sliding) de 5 minutos com slide de 1 minuto
        #    - window_size = 300s (5 minutos)
        #    - window_period = 60s (1 minuto)
        windowed = symbol_price | "SlidingWindow5mEvery1m" >> beam.WindowInto(
            window.SlidingWindows(size=300, period=60)
        )

        # ========= BRANCH A: ESTATÍSTICAS BÁSICAS 5m =========
        grouped_for_basic = windowed | "GroupBySymbolBasic5m" >> beam.GroupByKey()
        basic_stats_5m = grouped_for_basic | "ComputeBasicStats5m" >> beam.ParDo(
            SymbolBasicStats5m()
        )

        # ========= BRANCH B: VOLATILIDADE 5m =========
        grouped_for_vol = windowed | "GroupBySymbolVol5m" >> beam.GroupByKey()
        vol_stats_5m = grouped_for_vol | "ComputeVolatility5m" >> beam.ParDo(
            SymbolVolatility5m()
        )

        # ========= JOIN DAS DUAS VISÕES (CoGroupByKey) =========
        joined = (
            {
                "basic": basic_stats_5m,
                "vol": vol_stats_5m,
            }
            | "JoinBasicAndVol5m" >> beam.CoGroupByKey()
            | "MergeMetricsToJsonBytes5m" >> beam.Map(merge_basic_and_vol)
        )

        # 7) Escrever o JSON final no tópico de saída (sliding)
        _ = joined | "WriteToPubSubSliding" >> beam.io.WriteToPubSub(PATH_TOPIC_SAIDA)

    # Fim: esta execução gera o TEMPLATE no GCS (DATAFLOW_TEMPLATE_LOCATION_SLIDING).
    # O job de streaming será criado depois, pela UI do Dataflow ou via gcloud,
    # assim como feito com a pipeline tumbling.
