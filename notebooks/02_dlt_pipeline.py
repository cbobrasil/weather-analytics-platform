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
        dlt.read_stream("bronze_weather_raw")
           .withColumn("temp_amplitude", F.col("temp_max") - F.col("temp_min"))
           .withColumn("date", F.to_date("date"))
           .dropDuplicates(["city", "date"])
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
