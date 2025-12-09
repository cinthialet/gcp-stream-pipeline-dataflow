"""
Cloud Function: ingestão de preços de criptomoedas (Binance -> Pub/Sub).

Comportamento:
- A cada invocação HTTP da função:
  - por 5 minutos (300 segundos),
  - a cada 10 segundos,
  - busca preços de BTCUSDT, ETHUSDT e BNBUSDT na Binance,
  - publica uma mensagem JSON por símbolo no tópico Pub/Sub (PUBSUB_TOPIC_ENTRADA).

Variáveis de ambiente esperadas:
- PUBSUB_TOPIC_ENTRADA      (ex.: "crypto-prices-raw-teste")
- GOOGLE_CLOUD_PROJECT      (ex.: "crypto-watch-teste")
"""

import os  # módulo padrão para ler variáveis de ambiente e interagir com o sistema operacional
import json  # módulo padrão para converter dict <-> JSON (serialização)
import time  # módulo padrão para trabalhar com tempo em segundos (medir duração, sleeps)
from datetime import datetime, timedelta, timezone  # classes para lidar com datas, deltas de tempo e timezones

import requests  # biblioteca externa para fazer requisições HTTP (usada para chamar a API da Binance)
from google.cloud import pubsub_v1  # cliente oficial do Google Cloud Pub/Sub para Python


# --------- Configuração fixa ---------

# Lista de símbolos de criptomoedas que serão monitorados na API da Binance
SYMBOLS = ["BTCUSDT", "ETHUSDT", "BNBUSDT"]

# Duração total da execução desta função em segundos (5 minutos = 300 segundos)
# Se quiser testar mais rápido, basta reduzir este valor (ex.: 30 segundos)
TOTAL_DURATION_SEC = 300  # 5 * 60

# Intervalo em segundos entre cada rodada de coleta de preços (sleep do loop)
INTERVAL_SEC = 10

# URL base da API pública da Binance
BINANCE_BASE_URL = "https://api.binance.com"
# Endpoint específico para obter o preço atual (ticker) de um símbolo
TICKER_ENDPOINT = "/api/v3/ticker/price"

# Definição do timezone do Brasil (UTC-3), sem considerar horário de verão
BRAZIL_TZ = timezone(timedelta(hours=-3))

# Cria um cliente global do Pub/Sub, que será reutilizado em todas as chamadas
publisher = pubsub_v1.PublisherClient()


def fetch_price(symbol: str) -> float:
    """
    Busca o preço atual de um símbolo na Binance.

    Exemplo de resposta da Binance:
      {"symbol": "BTCUSDT", "price": "65000.12345678"}
    """
    # Monta a URL completa do endpoint de ticker
    url = f"{BINANCE_BASE_URL}{TICKER_ENDPOINT}"
    # Define os parâmetros de query string, informando qual símbolo queremos consultar
    params = {"symbol": symbol}

    # Faz a requisição GET para a API da Binance com timeout de 5 segundos
    resp = requests.get(url, params=params, timeout=5)

    # Lança uma exception se o status HTTP indicar erro (4xx ou 5xx)
    resp.raise_for_status()
    # Converte o corpo da resposta de JSON para dict Python
    data = resp.json()
    # Retorna o valor do preço como float (campo "price" vem como string)
    return float(data["price"])


def publish_to_pubsub(topic_path: str, message: dict) -> None:
    """
    Publica um dicionário Python como JSON no tópico Pub/Sub.
    """
    # Converte o dicionário em string JSON e depois em bytes, com encode (UTF-8), formato esperado pelo Pub/Sub
    data_bytes = json.dumps(message).encode("utf-8")
    # Chama o método publish do cliente Pub/Sub, enviando a mensagem para o tópico indicado
    resultado_publicacao = publisher.publish(topic_path, data=data_bytes)
    # Bloqueia até a publicação ser concluída, para garantir que não houve erro silencioso
    resultado_publicacao.result()


def main(request):
    """
    Entry point HTTP da Cloud Function.

    - Lê GOOGLE_CLOUD_PROJECT e PUBSUB_TOPIC_ENTRADA do ambiente.
    - Calcula o topic_path.
    - Executa o loop de coleta (Binance) e publicação (Pub/Sub)
      por TOTAL_DURATION_SEC segundos, com passos de INTERVAL_SEC.

    Logs:
    - Usa apenas print(), que vão para stdout e aparecem na observabilidade do Cloud Run.
    """
    # Lê o ID do projeto GCP a partir da variável de ambiente GOOGLE_CLOUD_PROJECT
    project_id = os.getenv("GOOGLE_CLOUD_PROJECT")
    # Lê o nome do tópico de entrada a partir da variável PUBSUB_TOPIC_ENTRADA
    topic_id = os.getenv("PUBSUB_TOPIC_ENTRADA")

    # Valida se as duas variáveis de ambiente obrigatórias foram definidas
    if not project_id or not topic_id:
        # Monta mensagem de erro indicando variáveis ausentes
        msg = (
            "Erro de configuração: GOOGLE_CLOUD_PROJECT ou PUBSUB_TOPIC_ENTRADA "
            "não definidos nas variáveis de ambiente."
        )
        # Registra o erro nos logs (Cloud Logging)
        print(msg)
        # Retorna status HTTP 500 com a mensagem de erro
        return msg, 500

    # Monta o caminho completo do tópico Pub/Sub no formato exigido pelo cliente:
    # "projects/{project_id}/topics/{topic_id}"
    topic_path = publisher.topic_path(project_id, topic_id)

    # Log inicial indicando início da execução da função
    print("==== Iniciando execução da Cloud Function (crypto-prices-ingest) ====")
    print(f"Projeto: {project_id}")
    print(f"Tópico de entrada: {topic_id}")
    print(f"Símbolos: {SYMBOLS}")
    print(f"Duração fixa desta chamada: {TOTAL_DURATION_SEC}s")
    print(f"Intervalo entre coletas: {INTERVAL_SEC}s")

    # Marca o tempo de início da execução (segundos)
    start = time.time()
    # Contador de iterações do loop principal
    iterations = 0
    # Contador total de mensagens publicadas com sucesso
    total_msgs = 0

    # Loop principal que roda até que o tempo total de execução seja atingido
    while time.time() - start < TOTAL_DURATION_SEC:
        # Calcula o horário atual no fuso do Brasil (UTC-3) e formata em ISO 8601
        now_br = datetime.now(BRAZIL_TZ).isoformat()
        # Incrementa o contador de iterações
        iterations += 1

        # Linha em branco no log para separar visualmente as iterações
        print("")
        # Logando o número da iteração atual e o event_time base utilizado nas mensagens
        print(f"--- Iteração {iterations} | event_time base (BR): {now_br} ---")

        # Percorre cada símbolo configurado para monitoramento
        for symbol in SYMBOLS:
            try:
                # Busca o preço atual do símbolo na Binance
                price = fetch_price(symbol)
                # Monta o dicionário com os dados que serão enviados ao Pub/Sub
                message = {
                    "exchange": "binance",  # nome da exchange/fonte dos dados
                    "symbol": symbol,       # símbolo da criptomoeda (ex.: BTCUSDT)
                    "price": price,         # preço numérico retornado pela API
                    "event_time": now_br,   # horário BR da extração do dado na API
                    "source": "binance_api_v3_ticker_price",  # indicação do endpoint usado
                }
                # Publica a mensagem no tópico Pub/Sub configurado
                publish_to_pubsub(topic_path, message)
                # Incrementa o total de mensagens publicadas com sucesso
                total_msgs += 1
                # Logando sucesso na publicação para aquele símbolo
                print(f"[OK] {symbol} -> preço={price}")
            except Exception as e:
                # Em caso de erro (na chamada da API ou na publicação), loga o erro com o símbolo afetado
                print(f"[ERRO] {symbol}: {e}")

        # Ao final da iteração, loga o total acumulado de mensagens publicadas até agora
        print(f"Fim da iteração {iterations}, mensagens acumuladas: {total_msgs}")
        # Aguarda o intervalo configurado antes de iniciar a próxima iteração
        time.sleep(INTERVAL_SEC)

    # Calcula a duração real aproximada da execução, em segundos inteiros
    duracao_real = int(time.time() - start)
    # Monta uma string de resumo com principais métricas da execução
    resumo = (
        f"OK - projeto={project_id}, topico={topic_id}, "
        f"ciclos={iterations}, mensagens_publicadas={total_msgs}, "
        f"duracao_real_approx={duracao_real}s"
    )
    # Linha em branco para separar o bloco final no log
    print("")
    # Log indicando que a execução chegou ao fim
    print("==== Execução concluída ====")
    # Logando o resumo final da execução
    print(resumo)

    # Retorna o resumo como resposta HTTP (aparece no curl/cliente HTTP) com status 200
    return resumo, 200
