# Crypto Watch - ETL Streaming na cloud GCP

Pipeline de streaming em Python para monitoramento de preços de criptomoedas em tempo real na Google Cloud Platform.

- **Cloud**: GCP (Cloud Functions Gen2, Pub/Sub, Dataflow, BigQuery, Cloud Storage)
- **Linguagem**: Python 3.9+
- **Processamento**: Apache Beam (DataflowRunner)
- **Bibliotecas**: requests, google-cloud-pubsub, python-dotenv, apache-beam[gcp]

## Visão Geral

Este projeto ingere preços de criptomoedas selecionadas da API da Binance, publica no Pub/Sub e processa em tempo real com Dataflow (Apache Beam) utilizando dois tipos de janelas temporais:

- **Tumbling 1 minuto**: Janela fixa de 1m, para registrar o candle oficial por minuto com lógica de detecção de micro-spikes
- **Sliding 5 minutos**: Janela deslizante de 5m, para registrar a volatilidade recente do valor da criptomoeda (recalculada a cada 1 minuto)

## Caso de Uso - Área de Negócio

O time de risco solicitou monitoramento **near real time** de criptomoedas para responder:

> _Near real time (quase tempo real) porque há latência de segundos entre o evento e sua disponibilização no BigQuery, devido ao processamento em janelas temporais (os dados só são emitidos após o fechamento da janela de 1 ou 5 minutos). Diferente de "real time" puro, onde a latência seria de milissegundos._

| Pergunta de Negócio                                  | Pipeline    |
| ---------------------------------------------------- | ----------- |
| Qual foi a média/mín/máx por minuto de cada símbolo? | Tumbling 1m |
| Quais minutos tiveram micro-spikes (variação > 1%)?  | Tumbling 1m |
| Como está a volatilidade dos últimos 5 min?          | Sliding 5m  |
| Quais janelas tiveram alta volatilidade (> 0.5%)?    | Sliding 5m  |

**Criptomoedas monitoradas (símbolos)**: `BTCUSDT`, `ETHUSDT`, `BNBUSDT`

**Requisitos adicionais**:

- Tabelas SQL para análise histórica e dashboards
- Flexibilidade para adicionar alarmes de monitoramento no futuro para micro-spikes e alta volatilidade

## Arquitetura

![Arquitetura do Projeto](pictures/arquitetura.png)

## Componentes

- **Google Cloud Function - GCF** (integração com API para extração de dados)
- **Pub/Sub** (sistema de mensageria assíncrono que desacopla `produtores` - quem escreve mensagens no tópico - e `consumidores` - quem lê as mensagens via subscription/assinatura -, permitindo ingestão em tempo real com entrega garantida e múltiplas subscriptions por tópico)
- **Google Cloud Storage - GCS** (armazenamento de templates customizados do Dataflow, gerados pelos códigos)
- **Dataflow** (processamento e transformação de dados com Apache Beam)
- **Google BigQuery** (camada analítica de tabelas SQL)

## Descrição da Arquitetura e decisões técnicas

O fluxo de dados segue o padrão **produtor → mensageria → processamento → armazenamento**:

1. **Cloud Function → Pub/Sub (tópico de entrada)**: A função extrai preços da API da Binance a cada 10 segundos e publica no tópico `crypto-prices-raw`. O Pub/Sub garante entrega confiável e desacopla a ingestão do processamento. _Nota: o limite de 5 minutos de execução e intervalo de 10 segundos são para contenção de custos da PoC._

2. **Pub/Sub → Dataflow (pipelines customizadas)**: Duas subscriptions no tópico de entrada alimentam pipelines independentes:

   - `crypto-prices-raw-tumbling-sub` → pipeline de janela fixa (1 min)
   - `crypto-prices-raw-sliding-sub` → pipeline de janela deslizante (5 min)

   Os **templates customizados** dessas pipelines são gerados pelos scripts `crypto_streaming_dataflow-tumbling.py` e `crypto_streaming_dataflow-sliding.py`, e ficam armazenados no **Cloud Storage**, permitindo versionamento e deploy via console ou CLI. _Nota: nesta PoC os templates são gerados manualmente. Em produção, isso pode ser automatizado via CI/CD (ex: Cloud Build com trigger no push do repositório) ou orquestrador como Airflow/Cloud Composer para re-deploy programado._

3. **Dataflow → Pub/Sub (tópicos de saída)**: As pipelines publicam os dados agregados em tópicos separados (`crypto-prices-aggregated-tumbling` e `crypto-prices-aggregated-sliding`). Essa decisão permite flexibilidade para o requisito adicional pedido - adicionar alarmes (novos consumidores) no futuro (ex: sistema de alarmes para micro-spikes e alta volatilidade), **sem modificar as pipelines existentes**. _Nota: cada pipeline precisa de sua própria subscription no tópico de entrada, pois ao consumir uma mensagem o Dataflow faz o "ack" (confirmação) e ela é removida daquela subscription — subscriptions separadas garantem que ambas recebam todas as mensagens._

4. **Pub/Sub → BigQuery (templates padrão)**: Jobs do Dataflow usando o **template nativo** "Pub/Sub Subscription to BigQuery" consomem os tópicos agregados e gravam nas tabelas `tumbling_1m_candles` e `sliding_5m_volatility`. O BigQuery atende o requisito de tabelas SQL para análise histórica e dashboards.

### Screenshots GCP

|                 Cloud Function Logs                 |             Pub/Sub Tópicos             |              Dataflow Jobs              |
| :-------------------------------------------------: | :-------------------------------------: | :-------------------------------------: |
| ![Cloud Function](pictures/cloud_function_logs.png) | ![Pub/Sub](pictures/pubsub_topicos.png) | ![Dataflow](pictures/dataflow_jobs.png) |

|                Pub/Sub Subscriptions                |               BigQuery Tumbling                |               BigQuery Sliding               |
| :-------------------------------------------------: | :--------------------------------------------: | :------------------------------------------: |
| ![Subscriptions](pictures/pubsub_subscriptions.png) | ![BQ Tumbling](pictures/bq-tumbling-table.png) | ![BQ Sliding](pictures/bq-sliding-table.png) |

## Estrutura do Projeto

```
crypto-watch/
├── main.py                              # Cloud Function (Binance → Pub/Sub)
├── crypto_streaming_dataflow-tumbling.py # Pipeline Beam - janela fixa 1 min
├── crypto_streaming_dataflow-sliding.py  # Pipeline Beam - janela deslizante 5 min
├── requirements.txt                      # Dependências Python
├── .env.example                          # Template de variáveis de ambiente
├── output/                               # Amostras CSV das saídas agregadas nas tabelas do BigQuery
│   ├── crypto_streaming.tumbling_1m_candles.csv
│   └── crypto_streaming.sliding_5m_volatility.csv
└── pictures/                             # Screenshots da infraestrutura GCP e Arquitetura no Excalidraw
```

## Componentes em detalhes

### 1. Cloud Function (`main.py`)

Função HTTP que executa por 5 minutos a cada invocação:

- Coleta preços a cada 10 segundos da API da Binance
- Publica uma mensagem JSON por símbolo no Pub/Sub

**Payload publicado:**

```json
{
  "exchange": "binance",
  "symbol": "BTCUSDT",
  "price": 91234.56, # ja convertido para float
  "event_time": "2024-12-07T18:20:00-03:00", # ja convertido para horario BR (UTC-3)
  "source": "binance_api_v3_ticker_price"
}
```

### 2. Pipeline Tumbling 1m (`crypto_streaming_dataflow-tumbling.py`)

Janela fixa de 60 segundos - cada evento pertence a um único minuto.

**Métricas calculadas:**
| Campo | Descrição |
|-------|-----------|
| `avg_price` | Média aritmética dos preços coletados na janela de 1 minuto |
| `min_price` | Menor preço registrado na janela |
| `max_price` | Maior preço registrado na janela |
| `event_count_basic` | Quantidade de mensagens recebidas na janela |
| `range_abs` | Amplitude absoluta: `max_price - min_price` (variação em USD) |
| `range_pct` | Amplitude percentual: `range_abs / avg_price` (variação relativa ao preço médio) |
| `is_spike` | Flag booleano: `true` se `range_pct > 0.01` (spike = variação > 1% no minuto) |
| `event_count_spike` | Quantidade de mensagens na janela SE `is_spike=true`, senão 0 (quantidade de eventos da janela que tiveram spike) |

**Exemplo de saída:**

```json
{
  "symbol": "BTCUSDT",
  "window_start": "2024-12-07T21:10:00Z",
  "window_end": "2024-12-07T21:11:00Z",
  "avg_price": 91270.12,
  "min_price": 91249.07,
  "max_price": 91295.4,
  "event_count_basic": 6,
  "range_abs": 46.33,
  "range_pct": 0.0005,
  "is_spike": false,
  "event_count_spike": 0
}
```

### 3. Pipeline Sliding 5m (`crypto_streaming_dataflow-sliding.py`)

Janela deslizante de 5 minutos com passo de 1 minuto - cada evento pode participar de até 5 janelas sobrepostas.

**Métricas calculadas:**
| Campo | Descrição |
|-------|-----------|
| `avg_price_5m` | Média aritmética dos preços coletados na janela de 5 minutos |
| `min_price_5m` | Menor preço registrado na janela |
| `max_price_5m` | Maior preço registrado na janela |
| `event_count_5m` | Quantidade de mensagens recebidas na janela |
| `stddev_price_5m` | Desvio-padrão dos preços na janela (quanto maior, mais o preço oscilou) |
| `vol_ratio_5m` | Volatilidade relativa: `stddev_price_5m / avg_price_5m` (oscilação em relação ao preço médio) |
| `is_high_volatility_5m` | Flag booleano: `true` se `vol_ratio_5m > 0.005` (alta volatilidade = variação > 0.5%) |
| `event_count_vol_5m` | Quantidade de mensagens na janela SE `is_high_volatility_5m=true`, senão 0 (quantidade de eventos da janela que tiveram alta volatilidade) |

**Exemplo de saída:**

```json
{
  "symbol": "BTCUSDT",
  "window_start": "2024-12-07T21:10:00Z",
  "window_end": "2024-12-07T21:15:00Z",
  "avg_price_5m": 91271.49,
  "min_price_5m": 91249.07,
  "max_price_5m": 91295.4,
  "event_count_5m": 19,
  "stddev_price_5m": 12.5,
  "vol_ratio_5m": 0.00014,
  "is_high_volatility_5m": false,
  "event_count_vol_5m": 0
}
```

## Configuração

### Pré-requisitos

- Python 3.9+
- Conta GCP com os serviços habilitados: Cloud Functions, Pub/Sub, Dataflow, BigQuery
- Service Account com permissões adequadas
- gcloud CLI configurado

### Variáveis de Ambiente

Crie um arquivo `.env` baseado no `.env.example`. _Nota: os nomes abaixo são os utilizados nesta PoC, mas podem ser personalizados._

```bash
# Credenciais
GOOGLE_APPLICATION_CREDENTIALS=/caminho/para/service-account.json

# Projeto e Região
GCP_PROJECT_ID=crypto-watch-teste
GCP_REGION=regiao-gcp-escolhida

# Storage / Dataflow
GCS_BUCKET=crypto-watch-teste-bucket
DATAFLOW_STAGING_LOCATION=gs://crypto-watch-teste-bucket/staging
DATAFLOW_TEMP_LOCATION=gs://crypto-watch-teste-bucket/temp
DATAFLOW_TEMPLATE_LOCATION_TUMBLING=gs://crypto-watch-teste-bucket/templates/crypto-streaming-tumbling
DATAFLOW_TEMPLATE_LOCATION_SLIDING=gs://crypto-watch-teste-bucket/templates/crypto-streaming-sliding

# Pub/Sub
PUBSUB_TOPIC_ENTRADA=crypto-prices-raw-teste
PUBSUB_TOPIC_SAIDA_TUMBLING=crypto-prices-aggregated-tumbling
PUBSUB_TOPIC_SAIDA_SLIDING=crypto-prices-aggregated-sliding
SUBSCRIPTION_ENTRADA_ID_TUMBLING=crypto-prices-raw-tumbling-sub
SUBSCRIPTION_ENTRADA_ID_SLIDING=crypto-prices-raw-sliding-sub
```

### Instalação

```bash
# Clonar o repositório
git clone https://github.com/seu-usuario/crypto-watch.git
cd crypto-watch

# Criar ambiente virtual
python -m venv crypto-watch-env
source crypto-watch-env/bin/activate  # Linux/Mac

# Instalar dependências
pip install -r requirements.txt
```

## Execução

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           ORDEM DE EXECUÇÃO                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│   ┌───────────────┐      ┌───────────────┐      ┌───────────────┐          │
│   │ 1. BigQuery   │ ───▶ │ 2. Pub/Sub    │ ───▶ │ 3. Templates  │          │
│   │    Tabelas    │      │    Tópicos    │      │    Dataflow   │          │
│   └───────────────┘      └───────────────┘      └───────────────┘          │
│                                                        │                    │
│                                                        ▼                    │
│   ┌───────────────┐      ┌───────────────┐      ┌───────────────┐          │
│   │ 6. Executar   │ ◀─── │ 5. Deploy     │ ◀─── │ 4. Jobs       │          │
│   │    Function   │      │    Function   │      │    Dataflow   │          │
│   └───────────────┘      └───────────────┘      └───────────────┘          │
│          │                                                                  │
│          ▼                                                                  │
│   ┌───────────────┐                                                         │
│   │ 7. Checar     │                                                         │
│   │    BigQuery   │                                                         │
│   └───────────────┘                                                         │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 1. Criar Dataset e Tabelas no BigQuery com Particionamento e Cluster

No Console GCP → BigQuery:

### **1.1. Criar Dataset:**

- Dataset ID: `crypto_streaming`

### **1.2. Criar tabela `tumbling_1m_candles`:**

| Campo             | Tipo      |
| ----------------- | --------- |
| symbol            | STRING    |
| window_start      | TIMESTAMP |
| window_end        | TIMESTAMP |
| avg_price         | FLOAT64   |
| min_price         | FLOAT64   |
| max_price         | FLOAT64   |
| event_count_basic | INT64     |
| range_abs         | FLOAT64   |
| range_pct         | FLOAT64   |
| is_spike          | BOOL      |
| event_count_spike | INT64     |

### **Estratégia de Otimização de Query**

- **Partition by**: `window_start` (TIMESTAMP, granularidade Day) — coluna de início da janela temporal; escolhida por ser filtro comum nas análises de negócio para esse case (ex: `WHERE DATE(window_start) = '2025-12-07'`)
- **Cluster by**: `symbol` — escolhido por ser filtro comum nas análises de negócio para esse case (ex: `WHERE symbol = 'BTCUSDT'`)

> _`Partition` divide a tabela fisicamente por data — queries com filtro de data vão direto na partição, evitando full table scan, reduzindo custo e tempo de execução. `Cluster` organiza os dados dentro de cada partição por símbolo — queries filtradas por símbolo ficam mais rápidas pois os dados do mesmo símbolo ficam fisicamente próximos._

### **1.3. Criar tabela `sliding_5m_volatility`:**

Segue mesma estratégia de otimização de query da tabela anterior

| Campo                 | Tipo      |
| --------------------- | --------- |
| symbol                | STRING    |
| window_start          | TIMESTAMP |
| window_end            | TIMESTAMP |
| avg_price_5m          | FLOAT64   |
| min_price_5m          | FLOAT64   |
| max_price_5m          | FLOAT64   |
| event_count_5m        | INT64     |
| stddev_price_5m       | FLOAT64   |
| vol_ratio_5m          | FLOAT64   |
| is_high_volatility_5m | BOOL      |
| event_count_vol_5m    | INT64     |

- **Partition by**: `window_start` (TIMESTAMP, granularidade Day)
- **Cluster by**: `symbol`

### 2. Criar recursos Pub/Sub

```bash
# Criar tópicos Pub/Sub
gcloud pubsub topics create crypto-prices-raw
gcloud pubsub topics create crypto-prices-aggregated-tumbling
gcloud pubsub topics create crypto-prices-aggregated-sliding

# Criar subscriptions
gcloud pubsub subscriptions create crypto-prices-raw-tumbling-sub \
  --topic=crypto-prices-raw

gcloud pubsub subscriptions create crypto-prices-raw-sliding-sub \
  --topic=crypto-prices-raw
```

### 3. Gerar templates do Dataflow

```bash
# Template Tumbling (janela fixa 1 min)
python crypto_streaming_dataflow-tumbling.py

# Template Sliding (janela deslizante 5 min)
python crypto_streaming_dataflow-sliding.py
```

### 4. Executar jobs do Dataflow

Via Console GCP. São 4 jobs no total: 2 pipelines customizadas + 2 templates nativos Pub/Sub→BigQuery.

_Nota: para rodar na conta de créditos gratuitos do GCP, os jobs foram configurados com o mínimo de recursos — 1 worker por job, na região us-central1 (que permitiu executar os 4 jobs simultaneamente). Workers são as máquinas virtuais que processam os dados; mais workers = processamento mais rápido (maior paralelismo), mas também maior custo. Para esta PoC com baixo volume de dados, 1 worker por job é suficiente._

**Pipelines customizadas (templates gerados pelos scripts):**

- `crypto-streaming-tumbling-job-vfinal`
- `crypto-streaming-sliding-job-vfinal`

**Templates nativos Pub/Sub Subscription to BigQuery:**

- `pubsub-to-bq-tumbling-job-vfinal`
- `pubsub-to-bq-sliding-job-vfinal`

### 5. Deploy da Cloud Function

```bash
gcloud functions deploy crypto-prices-ingest \
  --gen2 \
  --runtime=python311 \
  --trigger-http \
  --entry-point=main \
  --source=. \
  --set-env-vars="GOOGLE_CLOUD_PROJECT=crypto-watch-teste,PUBSUB_TOPIC_ENTRADA=crypto-prices-raw-teste"
```

### 6. Executar a Cloud Function

Após o deploy, execute a função via URL retornada:

```bash
curl https://us-central1-crypto-watch-teste.cloudfunctions.net/crypto-prices-ingest
```

> _A função roda por 5 minutos, mas a partir do minuto 2 já é possível visualizar dados no BigQuery — evidenciando o processamento em streaming near real time._

### 7. Checar dados no BigQuery

Após a execução, valide os dados nas tabelas:

```sql
-- Tabela de candles (janela fixa 1 min)
SELECT * FROM `crypto-watch-teste.crypto_streaming.tumbling_1m_candles`;

-- Tabela de volatilidade (janela deslizante 5 min)
SELECT * FROM `crypto-watch-teste.crypto_streaming.sliding_5m_volatility`;
```

> _Não é necessário LIMIT pois a PoC roda por apenas 5 minutos, gerando poucos registros. Os arquivos em `output/` contêm o resultado dessas queries exportado em CSV._

## **Importante**

Após a PoC, interrompa os jobs do Dataflow e delete os recursos do GCP para evitar custos — os jobs de streaming cobram por tempo de máquina ativa, mesmo sem processar dados. Durante esta PoC, foi observado no console um custo de aproximadamente **US$ 0,30 por ~2,5 horas** de job executando, mesmo sem ler/processar dados, evidenciando que o Dataflow streaming é um recurso custoso que deve ser monitorado.

## Contato

[https://www.linkedin.com/in/cinthialpsantos/](https://www.linkedin.com/in/cinthialpsantos/)
