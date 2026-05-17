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

def get_coordinates(city: str) -> tuple:
    url = (
        f"https://geocoding-api.open-meteo.com/v1/search"
        f"?name={city}&count=1&language=en&format=json"
    )
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    data = response.json()
    if not data.get("results"):
        raise ValueError(f"City not found by geocoding API: {city}")
    result = data["results"][0]
    return result["latitude"], result["longitude"]

def fetch_weather(city: str) -> dict:
    lat, lon = get_coordinates(city)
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
