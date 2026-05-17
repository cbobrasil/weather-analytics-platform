# Weather Analytics Platform

Pipeline de dados climáticos para comparação de cidades europeias, construída com Databricks Asset Bundles (DAB) e Delta Live Tables (DLT).

## Stack

- **Databricks Asset Bundles (DAB)** — infraestrutura como código, multi-ambiente
- **Delta Live Tables (DLT)** — pipeline declarativa com quality expectations
- **Open-Meteo API** — dados climáticos gratuitos, sem API key
- **Delta Lake** — armazenamento em camadas Bronze / Silver / Gold

## Arquitectura

```
Open-Meteo API
      ↓
  [Task 1] 01_ingest_weather.py  →  bronze_weather_raw
      ↓
  [Task 2] DLT Pipeline          →  silver_weather_clean
                                 →  gold_city_comparison
                                 →  gold_daily_ranking
      ↓
  [Task 3] 03_validate.py        →  validação de qualidade
```

## Cidades cobertas

Lisboa, Porto, Madrid, Barcelona, Paris, Berlim, Roma, Amsterdão

## Tabelas

| Camada | Tabela | Descrição |
|---|---|---|
| Bronze | `bronze_weather_raw` | Raw da API, append diário |
| Silver | `silver_weather_clean` | Limpos + validados com DLT Expectations |
| Gold | `gold_city_comparison` | Métricas agregadas por cidade |
| Gold | `gold_daily_ranking` | Ranking diário por temperatura máxima |

## Estrutura

```
weather-analytics-platform/
├── databricks.yml
├── resources/
│   └── weather_pipeline.yml
├── notebooks/
│   ├── 01_ingest_weather.py
│   ├── 02_dlt_pipeline.py
│   └── 03_validate.py
└── README.md
```

## Deploy

```bash
# Validar o bundle
databricks bundle validate

# Deploy para dev (default)
databricks bundle deploy

# Deploy para prod
databricks bundle deploy --target prod

# Correr o job manualmente
databricks bundle run weather_ingestion_job

# Correr em prod
databricks bundle run weather_ingestion_job --target prod
```

## Ambientes

| Target | Catalog | Schema |
|---|---|---|
| `dev` | main | weather_dev |
| `prod` | main | weather_prod |
