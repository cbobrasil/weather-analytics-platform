# 🌤️ Weather Analytics Platform
> DAB + Delta Live Tables | Open-Meteo API | Comparação de Cidades Europeias

---

## 📋 Visão Geral do Projeto

| Item | Detalhe |
|---|---|
| **Stack** | Databricks Asset Bundles (DAB) + Delta Live Tables (DLT) |
| **Fonte de dados** | Open-Meteo API (gratuita, sem API key) |
| **Produto final** | Comparação de métricas climáticas entre cidades europeias |
| **Orquestração** | Databricks Job com schedule diário |
| **Ambientes** | dev / prod |

---

## 🏗️ Arquitetura

```
Open-Meteo API
      ↓
  [Job Task 1] Notebook de Ingestão (Python)
      → grava JSON raw → Bronze Delta Table
      ↓
  [Job Task 2] DLT Pipeline
      → Bronze → Silver (limpeza + validação com Expectations)
      → Silver → Gold (métricas de comparação entre cidades)
      ↓
  [Job Task 3] Notebook de Validação
      → verifica contagens e qualidade do Gold
```

---

## 📁 Estrutura de Pastas

```
weather-analytics-platform/
│
├── databricks.yml                  # Bundle principal
│
├── resources/
│   └── weather_pipeline.yml        # Job + DLT pipeline resources
│
├── notebooks/
│   ├── 01_ingest_weather.py        # Chama API e grava Bronze
│   ├── 02_dlt_pipeline.py          # Define Silver + Gold com DLT
│   └── 03_validate.py              # Valida resultados pós-execução
│
└── README.md
```

---

## 📄 databricks.yml

```yaml
bundle:
  name: weather-analytics-platform

variables:
  catalog:
    default: main
  schema:
    default: weather_dev
  cities:
    default: "Lisbon,Porto,Madrid,Barcelona,Paris,Berlin,Rome,Amsterdam"

targets:
  dev:
    mode: development
    default: true
    variables:
      catalog: main
      schema: weather_dev

  prod:
    mode: production
    variables:
      catalog: main
      schema: weather_prod

include:
  - resources/weather_pipeline.yml
```

---

## 📄 resources/weather_pipeline.yml

```yaml
resources:
  jobs:
    weather_ingestion_job:
      name: "[${bundle.target}] Weather Ingestion"
      schedule:
        quartz_cron_expression: "0 0 6 * * ?"  # todos os dias às 6h
        timezone_id: "Europe/Lisbon"
      tasks:
        - task_key: ingest_raw
          notebook_task:
            notebook_path: ../notebooks/01_ingest_weather.py
            base_parameters:
              cities: ${var.cities}
              catalog: ${var.catalog}
              schema: ${var.schema}
          new_cluster:
            spark_version: "15.4.x-scala2.12"
            node_type_id: "i3.xlarge"
            num_workers: 1

        - task_key: run_dlt_pipeline
          depends_on:
            - task_key: ingest_raw
          pipeline_task:
            pipeline_id: ${resources.pipelines.weather_dlt_pipeline.id}

        - task_key: validate
          depends_on:
            - task_key: run_dlt_pipeline
          notebook_task:
            notebook_path: ../notebooks/03_validate.py
            base_parameters:
              catalog: ${var.catalog}
              schema: ${var.schema}
          new_cluster:
            spark_version: "15.4.x-scala2.12"
            node_type_id: "i3.xlarge"
            num_workers: 1

  pipelines:
    weather_dlt_pipeline:
      name: "[${bundle.target}] Weather DLT Pipeline"
      catalog: ${var.catalog}
      target: ${var.schema}
      development: true
      continuous: false
      libraries:
        - notebook:
            path: ../notebooks/02_dlt_pipeline.py
      configuration:
        catalog: ${var.catalog}
        schema: ${var.schema}
      clusters:
        - label: default
          num_workers: 1
```

---

## 📄 notebooks/01_ingest_weather.py

```python
# Databricks notebook source

# COMMAND ----------
# Parâmetros recebidos do Job
dbutils.widgets.text("cities", "Lisbon,Porto,Madrid")
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "weather_dev")

cities  = dbutils.widgets.get("cities").split(",")
catalog = dbutils.widgets.get("catalog")
schema  = dbutils.widgets.get("schema")

# COMMAND ----------
import requests
from pyspark.sql import Row
from datetime import date, timedelta

def fetch_weather(city: str) -> dict:
    """
    Chama Open-Meteo para os últimos 7 dias.
    Sem API key necessária.
    """
    # Coordenadas hardcoded para simplicidade — pode evoluir para geocoding
    coords = {
        "Lisbon":    (38.717, -9.142),
        "Porto":     (41.157, -8.629),
        "Madrid":    (40.416, -3.703),
        "Barcelona": (41.385,  2.173),
        "Paris":     (48.856,  2.352),
        "Berlin":    (52.520, 13.405),
        "Rome":      (41.902, 12.496),
        "Amsterdam": (52.370,  4.895),
    }

    lat, lon = coords.get(city, (0, 0))
    end_date   = date.today().isoformat()
    start_date = (date.today() - timedelta(days=7)).isoformat()

    url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}"
        f"&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,"
        f"windspeed_10m_max,weathercode"
        f"&start_date={start_date}&end_date={end_date}"
        f"&timezone=Europe%2FLisbon"
    )

    response = requests.get(url, timeout=10)
    response.raise_for_status()
    return response.json()

# COMMAND ----------
rows = []
for city in cities:
    data  = fetch_weather(city.strip())
    daily = data["daily"]

    for i, day in enumerate(daily["time"]):
        rows.append(Row(
            city                 = city.strip(),
            date                 = day,
            temp_max             = daily["temperature_2m_max"][i],
            temp_min             = daily["temperature_2m_min"][i],
            precipitation_sum    = daily["precipitation_sum"][i],
            windspeed_max        = daily["windspeed_10m_max"][i],
            weathercode          = daily["weathercode"][i],
            ingested_at          = str(date.today()),
        ))

df = spark.createDataFrame(rows)

# COMMAND ----------
# Grava na camada Bronze — append (histórico acumulativo)
(
    df.write
      .format("delta")
      .mode("append")
      .option("mergeSchema", "true")
      .saveAsTable(f"`{catalog}`.`{schema}`.bronze_weather_raw")
)

print(f"✅ Ingestão completa: {df.count()} registos gravados em bronze_weather_raw")
```

---

## 📄 notebooks/02_dlt_pipeline.py

```python
# Databricks notebook source
import dlt
from pyspark.sql import functions as F

# Lê configurações passadas pelo bundle
catalog = spark.conf.get("catalog", "main")
schema  = spark.conf.get("schema",  "weather_dev")

# ─────────────────────────────────────────────
# SILVER — limpeza + expectations de qualidade
# ─────────────────────────────────────────────
@dlt.table(
    name    = "silver_weather_clean",
    comment = "Dados climáticos limpos com validações de qualidade",
)
@dlt.expect_or_drop("temperatura_valida",    "temp_max BETWEEN -50 AND 60")
@dlt.expect_or_drop("temperatura_logica",    "temp_max >= temp_min")
@dlt.expect_or_drop("precipitacao_valida",   "precipitation_sum >= 0")
@dlt.expect_or_drop("vento_valido",          "windspeed_max >= 0")
@dlt.expect_or_drop("data_nao_nula",         "date IS NOT NULL")
@dlt.expect_or_drop("cidade_nao_nula",       "city IS NOT NULL")
def silver_weather_clean():
    return (
        dlt.read_stream("bronze_weather_raw")  # lê da Bronze
           .withColumn("temp_amplitude", F.col("temp_max") - F.col("temp_min"))
           .withColumn("date", F.to_date("date"))
           .dropDuplicates(["city", "date"])   # evita duplicados em re-execuções
    )

# ─────────────────────────────────────────────
# GOLD — métricas de comparação entre cidades
# ─────────────────────────────────────────────
@dlt.table(
    name    = "gold_city_comparison",
    comment = "Métricas agregadas por cidade para comparação europeia",
)
def gold_city_comparison():
    return (
        dlt.read("silver_weather_clean")
           .groupBy("city")
           .agg(
               F.round(F.avg("temp_max"),          2).alias("avg_temp_max"),
               F.round(F.avg("temp_min"),          2).alias("avg_temp_min"),
               F.round(F.avg("temp_amplitude"),    2).alias("avg_amplitude"),
               F.round(F.max("temp_max"),          2).alias("record_high"),
               F.round(F.min("temp_min"),          2).alias("record_low"),
               F.round(F.avg("precipitation_sum"), 2).alias("avg_precipitation"),
               F.round(F.avg("windspeed_max"),     2).alias("avg_windspeed"),
               F.count("*").alias("days_recorded"),
           )
           .orderBy(F.desc("avg_temp_max"))
    )

@dlt.table(
    name    = "gold_daily_ranking",
    comment = "Ranking diário de cidades por temperatura máxima",
)
def gold_daily_ranking():
    from pyspark.sql.window import Window

    window = Window.partitionBy("date").orderBy(F.desc("temp_max"))

    return (
        dlt.read("silver_weather_clean")
           .withColumn("rank_temp", F.rank().over(window))
           .select("date", "city", "temp_max", "temp_min",
                   "precipitation_sum", "rank_temp")
    )
```

---

## 📄 notebooks/03_validate.py

```python
# Databricks notebook source

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema",  "weather_dev")

catalog = dbutils.widgets.get("catalog")
schema  = dbutils.widgets.get("schema")

# COMMAND ----------
# Verifica se as tabelas Gold foram populadas
tables = ["bronze_weather_raw", "silver_weather_clean",
          "gold_city_comparison", "gold_daily_ranking"]

for table in tables:
    count = spark.table(f"`{catalog}`.`{schema}`.{table}").count()
    assert count > 0, f"❌ Tabela {table} está vazia!"
    print(f"✅ {table}: {count} registos")

# COMMAND ----------
# Verifica que todas as cidades esperadas estão no Gold
expected_cities = {"Lisbon","Porto","Madrid","Barcelona",
                   "Paris","Berlin","Rome","Amsterdam"}

gold = spark.table(f"`{catalog}`.`{schema}`.gold_city_comparison")
actual_cities = {r.city for r in gold.select("city").collect()}
missing = expected_cities - actual_cities

if missing:
    print(f"⚠️  Cidades em falta no Gold: {missing}")
else:
    print("✅ Todas as cidades presentes no Gold")

# COMMAND ----------
display(gold.orderBy("avg_temp_max", ascending=False))
```

---

## 🚀 Comandos DAB

```bash
# Instalar a CLI do Databricks (se ainda não tiver)
pip install databricks-cli

# Autenticar
databricks configure --token

# Validar o bundle (sempre antes de fazer deploy)
databricks bundle validate

# Deploy para dev (target default)
databricks bundle deploy

# Deploy para prod
databricks bundle deploy --target prod

# Correr o job manualmente em dev
databricks bundle run weather_ingestion_job

# Correr o job em prod
databricks bundle run weather_ingestion_job --target prod

# Ver o estado do pipeline DLT
databricks bundle run weather_dlt_pipeline
```

---

## 📊 Tabelas Criadas no Databricks

| Camada | Tabela | Descrição |
|---|---|---|
| 🟫 Bronze | `bronze_weather_raw` | JSON raw da API, append diário |
| 🥈 Silver | `silver_weather_clean` | Dados limpos com expectations DLT |
| 🥇 Gold | `gold_city_comparison` | Métricas agregadas por cidade |
| 🥇 Gold | `gold_daily_ranking` | Ranking diário de cidades |

---

## ✅ DLT Expectations implementadas

| Expectation | Regra | Ação |
|---|---|---|
| `temperatura_valida` | temp_max entre -50°C e 60°C | Drop da linha |
| `temperatura_logica` | temp_max >= temp_min | Drop da linha |
| `precipitacao_valida` | precipitation_sum >= 0 | Drop da linha |
| `vento_valido` | windspeed_max >= 0 | Drop da linha |
| `data_nao_nula` | date IS NOT NULL | Drop da linha |
| `cidade_nao_nula` | city IS NOT NULL | Drop da linha |

---

## 🔜 Próximos Passos (evolução do projeto)

- [ ] Adicionar CI/CD com GitHub Actions (`bundle validate` no PR)
- [ ] Adicionar mais variáveis por ambiente (cluster size, node type)
- [ ] Expandir para mais cidades
- [ ] Adicionar Gold table de eventos extremos (ondas de calor, tempestades)
- [ ] Conectar a um Databricks SQL Dashboard

---

## 🔗 Recursos

- [Databricks Asset Bundles docs](https://docs.databricks.com/dev-tools/bundles/index.html)
- [Delta Live Tables docs](https://docs.databricks.com/delta-live-tables/index.html)
- [Open-Meteo API](https://open-meteo.com/)
