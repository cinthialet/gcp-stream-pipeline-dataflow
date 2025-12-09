"""
crypto_streaming_dataflow.py

Gera um TEMPLATE do Dataflow (modo streaming) para processar preços de
criptomoedas em janelas FIXAS (tumbling) de 1 minuto usando Apache Beam.

DEMANDA DE NEGÓCIO ATENDIDA POR JANELA FIXA
-------------------------------------------
O time de risco pediu um painel com o "comportamento oficial por minuto"
de cada cripto, para:

  1) Ter um registro consolidado por minuto civil (ex.: 10:00–10:01,
     10:01–10:02, ...), sem sobreposição entre janelas.
  2) Marcar quais minutos tiveram micro-spikes de preço (variação interna
     maior que um certo limite) para suporte a alertas intraminuto.

Perguntas de negócio que ESSA pipeline responde:

  - "Qual foi a média, mínima e máxima do BTC em cada minuto exato?"
  - "Em quais minutos o preço variou mais de X% dentro do próprio minuto?"
  - "Quantos ticks de preço chegaram em cada minuto, por símbolo?"

Por que JANELA FIXA (FixedWindows) é a escolha certa aqui?

  - Porque o objetivo é ter um "candle oficial por minuto", não uma
    visão móvel/rolante.
  - Cada evento pertence a UM ÚNICO minuto, o que facilita:
      * conciliar com outros sistemas que também fecham métricas por minuto,
      * comparar minuto a minuto (SLA, auditoria, alertas discretos),
      * desenhar gráficos de candles minuto-a-minuto.

DESENHO DA PIPELINE (TUMBLING 1m + JOIN)
----------------------------------------
1) Lê mensagens JSON de uma SUBSCRIPTION ligada ao tópico de entrada
   (ex.: crypto-prices-raw-teste).

2) Converte bytes -> dict (parse do JSON).

3) Extrai pares (symbol, price) de cada evento.

4) Aplica janelas FIXAS (FixedWindows) de 60 segundos.

5) A partir da mesma PCollection windowed, cria DUAS ramificações:

   - Ramo A (estatísticas básicas por minuto):
       * avg_price, min_price, max_price, event_count

   - Ramo B (intensidade intraminuto / micro-spike):
       * range_abs  = max_price - min_price
       * range_pct  = (max_price - min_price) / avg_price
       * is_spike   = range_pct > LIMITE (ex.: 1%)
       * event_count_spike = qtde de eventos no minuto SE is_spike == True, senão 0


6) Usa CoGroupByKey para juntar as duas visões em UMA LINHA por
   símbolo+janela:

   {
     "symbol": "BTCUSDT",
     "window_start": "...",
     "window_end":   "...",
     "avg_price": ...,
     "min_price": ...,
     "max_price": ...,
     "event_count_basic": ...,
     "range_abs": ...,
     "range_pct": ...,
     "is_spike": true/false
   }

7) Serializa em JSON (bytes) e publica no tópico Pub/Sub de saída
   (ex.: crypto-prices-aggregated).

Configuração via .env:
----------------------
- GCP_PROJECT_ID
- GCP_REGION
- GCS_BUCKET
- DATAFLOW_STAGING_LOCATION
- DATAFLOW_TEMP_LOCATION
- DATAFLOW_TEMPLATE_LOCATION   <- ONDE o template será salvo no GCS
- PUBSUB_TOPIC_ENTRADA
- PUBSUB_TOPIC_SAIDA
- SUBSCRIPTION_ENTRADA_ID
"""

import os                      # para ler variáveis de ambiente
import json                    # para trabalhar com JSON
import apache_beam as beam     # SDK do Apache Beam
from apache_beam import window # para trabalhar com janelas
from apache_beam.options.pipeline_options import PipelineOptions  # opções da pipeline
from dotenv import load_dotenv # para carregar o arquivo .env


# ==========================
# CARREGAR CONFIGURAÇÃO DO .env
# ==========================

# Lê o arquivo .env da raiz e joga as chaves/valores para os.environ[...]
load_dotenv()

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
REGION = os.environ["GCP_REGION"]
GCS_BUCKET = os.environ["GCS_BUCKET"]
DATAFLOW_STAGING_LOCATION = os.environ["DATAFLOW_STAGING_LOCATION"]
DATAFLOW_TEMP_LOCATION = os.environ["DATAFLOW_TEMP_LOCATION"]
DATAFLOW_TEMPLATE_LOCATION = os.environ["DATAFLOW_TEMPLATE_LOCATION_TUMBLING"]
TOPIC_ENTRADA = os.environ["PUBSUB_TOPIC_ENTRADA"]
TOPIC_SAIDA = os.environ["PUBSUB_TOPIC_SAIDA_TUMBLING"]
SUBSCRIPTION_ENTRADA_ID = os.environ["SUBSCRIPTION_ENTRADA_ID_TUMBLING"]

# Caminho da subscription de entrada (Dataflow SEMPRE lê de subscription, não do tópico direto)
PATH_SUBSCRIPTION_ENTRADA = f"projects/{PROJECT_ID}/subscriptions/{SUBSCRIPTION_ENTRADA_ID}"

# Caminho do tópico de saída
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
# DoFn A: ESTATÍSTICAS BÁSICAS POR SÍMBOLO/JANELA (1 MINUTO)
# ==========================

class SymbolBasicStats1m(beam.DoFn):
    """
    Calcula estatísticas básicas por símbolo dentro de uma janela fixa
    de 1 minuto.

    Entrada:
      element = (symbol, iterable_de_prices)
      window  = janela Beam (WindowParam, injetado automaticamente).

    Saída:
      (symbol, dict_de_métricas)
      Exemplo:
        (
          "BTCUSDT",
          {
            "window_start": "...",
            "window_end":   "...",
            "avg_price": ...,
            "min_price": ...,
            "max_price": ...,
            "event_count": 6
          }
        )
    """

    def process(self, element, window=beam.DoFn.WindowParam):
        # Desempacota: symbol = chave, prices_iter = iterável com todos os preços da janela
        symbol, prices_iter = element

        # Converte o iterável em lista
        prices = list(prices_iter)

        # Se não houver preços, não emite nada
        if not prices:
            return

        # Estatísticas básicas na janela
        avg_price = sum(prices) / len(prices)
        min_price = min(prices)
        max_price = max(prices)
        event_count = len(prices)

        # Início e fim da janela em RFC3339 (amigável para BigQuery / logs)
        # NOTE: Adicionar mais info sobre esse rfc3339...
        window_start = window.start.to_rfc3339()
        window_end = window.end.to_rfc3339()

        stats = {
            "window_start": window_start,
            "window_end": window_end,
            "avg_price": avg_price,
            "min_price": min_price,
            "max_price": max_price,
            "event_count": event_count,
        }

        # Retorna (symbol, stats) para permitir CoGroupByKey depois
        yield (symbol, stats)


# ==========================
# DoFn B: INTENSIDADE / MICRO-SPIKE POR SÍMBOLO/JANELA
# ==========================

class SymbolRangeSpike1m(beam.DoFn):
    """
    Calcula a "intensidade" do movimento dentro do minuto, usando
    amplitude absoluta e percentual, e marca se houve um micro-spike.

    Regra de negócio de exemplo:
      - range_abs  = max_price - min_price
      - range_pct  = (max_price - min_price) / avg_price   (se avg_price > 0)
      - is_spike   = range_pct > 0.01  (variação interna maior que 1%)

    Entrada:
      element = (symbol, iterable_de_prices)
      window  = janela Beam (WindowParam).

    Saída:
      (symbol, dict_de_métricas_de_intensidade)
      Exemplo:
        (
          "BTCUSDT",
          {
            "window_start": "...",
            "window_end":   "...",
            "range_abs":  150.0,
            "range_pct":  0.0123,
            "is_spike":   True,
            "event_count_spike": 6
          }
        )

      Observação:
        - event_count_spike = número de eventos do minuto SE is_spike == True,
                              caso contrário = 0.
    """

    SPIKE_THRESHOLD = 0.01  # 1% por minuto

    def process(self, element, window=beam.DoFn.WindowParam):
        # Desempacota símbolo e iterável de preços
        symbol, prices_iter = element

        # Converte para lista
        prices = list(prices_iter)

        # Se não houver dados suficientes, não sinaliza spike
        if not prices:
            return

        min_price = min(prices)
        max_price = max(prices)
        event_count = len(prices)

        # Média para cálculo da variação percentual
        avg_price = sum(prices) / len(prices) if prices else 0.0

        # Amplitude absoluta dentro do minuto
        range_abs = max_price - min_price

        # Amplitude percentual; se avg_price for 0, deixa 0 para evitar divisão por zero
        range_pct = (range_abs / avg_price) if avg_price > 0 else 0.0

        # Regra de negócio: considera "micro-spike" se range_pct > threshold
        is_spike = range_pct > self.SPIKE_THRESHOLD

        # Janela em RFC3339
        window_start = window.start.to_rfc3339()
        window_end = window.end.to_rfc3339()

        spike_metrics = {
            "window_start": window_start,
            "window_end": window_end,
            "range_abs": range_abs,
            "range_pct": range_pct,
            "is_spike": is_spike,
            # conta apenas eventos de minutos que foram marcados como spike
            "event_count_spike": event_count if is_spike else 0,
        }

        # Retorna (symbol, spike_metrics) para CoGroupByKey
        yield (symbol, spike_metrics)


# ==========================
# FUNÇÃO AUXILIAR: MERGE DAS DUAS VISÕES APÓS CoGroupByKey
# ==========================

def merge_basic_and_spike(element: tuple) -> bytes:
    """
    Recebe o resultado do CoGroupByKey:

      element = (symbol, {"basic": [dict...], "spike": [dict...]})

    e devolve UM ÚNICO JSON em bytes por símbolo+janela, juntando:

      - estatísticas básicas (avg/min/max/event_count_basic)
      - intensidade do movimento (range_abs/range_pct/is_spike, event_count_spike)

    Exemplo de entrada:
      (
        "BTCUSDT",
        {
          "basic": [
            {
              "window_start": "...",
              "window_end":   "...",
              "avg_price": ...,
              "min_price": ...,
              "max_price": ...,
              "event_count": 6
            }
          ],
          "spike": [
            {
              "window_start": "...",
              "window_end":   "...",
              "range_abs":  ...,
              "range_pct":  ...,
              "is_spike":   True,
              event_count_spike: 2
            }
          ]
        }
      )

    Saída (bytes JSON):
      {
        "symbol": "BTCUSDT",
        "window_start": "...",
        "window_end": "...",
        "avg_price": ...,
        "min_price": ...,
        "max_price": ...,
        "event_count_basic": 6,
        "range_abs": ...,
        "range_pct": ...,
        "is_spike": true,
        "event_count_spike": 6
      }
    """
    symbol, grouped = element

    basic_list = grouped.get("basic", [])
    spike_list = grouped.get("spike", [])

    basic = basic_list[0] if basic_list else {}
    spike = spike_list[0] if spike_list else {}

    # window_start/window_end devem ser iguais nas duas visões; pega de basic ou spike
    window_start = basic.get("window_start") or spike.get("window_start")
    window_end = basic.get("window_end") or spike.get("window_end")

    merged = {
        "symbol": symbol,
        "window_start": window_start,
        "window_end": window_end,
        # métricas básicas
        "avg_price": basic.get("avg_price"),
        "min_price": basic.get("min_price"),
        "max_price": basic.get("max_price"),
        "event_count_basic": basic.get("event_count"),
        # métricas de intensidade / micro-spike
        "range_abs": spike.get("range_abs"),
        "range_pct": spike.get("range_pct"),
        "is_spike": spike.get("is_spike"),
        # agora só conta eventos em minutos COM spike; minutos normais vêm como 0
        "event_count_spike": spike.get("event_count_spike"),
    }

    json_str = json.dumps(merged)
    return json_str.encode("utf-8")

# ==========================
# DEFINIÇÃO DA PIPELINE E GERAÇÃO DO TEMPLATE
# ==========================

if __name__ == "__main__":
    """
    Monta as opções da pipeline para o Dataflow, lê preços de criptomoedas
    do Pub/Sub em modo streaming, agrega em janelas FIXAS de 1 minuto por
    símbolo, calcula:

      - estatísticas básicas (avg/min/max/event_count_basic)
      - intensidade do movimento (range_abs/range_pct/is_spike/event_count_spike)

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
         # NEW: diz pro Dataflow instalar esses pacotes no worker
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
        symbol_price = parsed | "ToSymbolPriceKV" >> beam.Map(
            lambda d: (d["symbol"], float(d["price"]))
        )

        # 4) Aplicar janela FIXA (tumbling) de 1 minuto
        windowed = symbol_price | "FixedWindow1m" >> beam.WindowInto(
            window.FixedWindows(60)
        )

        # ========= RAMO A: ESTATÍSTICAS BÁSICAS =========
        grouped_for_basic = windowed | "GroupBySymbolBasic" >> beam.GroupByKey()
        basic_stats = grouped_for_basic | "ComputeBasicStats1m" >> beam.ParDo(
            SymbolBasicStats1m()
        )

        # ========= RAMO B: INTENSIDADE / MICRO-SPIKE =========
        grouped_for_spike = windowed | "GroupBySymbolSpike" >> beam.GroupByKey()
        spike_stats = grouped_for_spike | "ComputeSpikeStats1m" >> beam.ParDo(
            SymbolRangeSpike1m()
        )

        # ========= JOIN DAS DUAS VISÕES (CoGroupByKey) =========
        joined = (
            {
                "basic": basic_stats,
                "spike": spike_stats,
            }
            | "JoinBasicAndSpike" >> beam.CoGroupByKey()
            | "MergeMetricsToJsonBytes" >> beam.Map(merge_basic_and_spike)
        )

        # 7) Escrever o JSON final no tópico de saída
        _ = joined | "WriteToPubSub" >> beam.io.WriteToPubSub(PATH_TOPIC_SAIDA)

    # Fim: esta execução gera o TEMPLATE no GCS (DATAFLOW_TEMPLATE_LOCATION).
    # O job de streaming será criado depois, pela UI do Dataflow ou via gcloud.
