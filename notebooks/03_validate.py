# Databricks notebook source

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema",  "weather_dev")

catalog = dbutils.widgets.get("catalog")
schema  = dbutils.widgets.get("schema")

# COMMAND ----------
# Verifica se as tabelas foram populadas em todas as camadas
tables = ["bronze_weather_raw", "silver_weather_clean",
          "gold_city_comparison", "gold_daily_ranking"]

for table in tables:
    count = spark.table(f"`{catalog}`.`{schema}`.{table}").count()
    assert count > 0, f"❌ Tabela {table} está vazia!"
    print(f"✅ {table}: {count} registos")

# COMMAND ----------
# Verifica que todas as cidades esperadas estão presentes no Gold
expected_cities = {"Lisbon", "Porto", "Madrid", "Barcelona",
                   "Paris", "Berlin", "Rome", "Amsterdam"}

gold = spark.table(f"`{catalog}`.`{schema}`.gold_city_comparison")
actual_cities = {r.city for r in gold.select("city").collect()}
missing = expected_cities - actual_cities

if missing:
    print(f"⚠️  Cidades em falta no Gold: {missing}")
else:
    print("✅ Todas as cidades presentes no Gold")

# COMMAND ----------
display(gold.orderBy("avg_temp_max", ascending=False))
