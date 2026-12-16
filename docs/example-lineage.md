# Example: lineage of the bundled sample repository

Generated with:

```bash
lineage-scan scan tests/fixtures/sample_repo -f mermaid -f markdown --min-confidence 0.6
```

The sample repository mixes Python (pandas, Spark, boto3, yfinance, Dagster assets stored by S3 and Snowflake IO
managers), SQL, dbt, Java (JDBC, Kafka), TypeScript, Go, Scala, R, a Jupyter notebook, YAML/.env configuration,
OpenAPI, Terraform, shell,
docker-compose, an Airflow DAG, a CloudFormation / SAM template (with a Step Functions state machine and a DMS task), Strimzi
Kafka Connect resources (Debezium CDC, S3 sink), a Terraform BigQuery module (a view over a table whose
schema is declared with `jsonencode`) and a Terraform module call (a reusable feature-store module named by its caller).
Edges below are flows with confidence >= 0.6; dashed edges are lower-confidence inferences.

```mermaid
flowchart LR
  classDef table fill:#4C78A8,stroke:#333,color:#fff
  classDef database fill:#2E5E8C,stroke:#333,color:#fff
  classDef file fill:#59A14F,stroke:#333,color:#fff
  classDef object_store fill:#76B7B2,stroke:#333,color:#fff
  classDef api fill:#F28E2B,stroke:#333,color:#fff
  classDef stream fill:#B07AA1,stroke:#333,color:#fff
  classDef queue fill:#9C755F,stroke:#333,color:#fff
  classDef market_data fill:#E15759,stroke:#333,color:#fff
  classDef unknown fill:#9D9D9D,stroke:#333,color:#fff
  d0[("bigquery://research_prod.signals")]:::table
  d1[("bigquery://research_prod.top_signals")]:::table
  d2{{"endpoint://internal/api/quotes"}}:::api
  d3[/"file://data/curated/prices/2024-01-02.parquet"/]:::file
  d4[/"file://data/curated/prices/#123;day#125;.parquet"/]:::file
  d5[/"file://data/factors/fama_french.csv"/]:::file
  d6[/"file://data/raw/eod_latest.csv"/]:::file
  d7[/"file://data/raw/holidays.json"/]:::file
  d8[/"file://output/factor_exposures.csv"/]:::file
  d9[/"file://output/signals_review.csv"/]:::file
  d10[/"file://snapshots/#123;symbol#125;.json"/]:::file
  d11>"firehose://md-ticks-to-lake"]:::stream
  d12[("glue://features.carry")]:::table
  d13[("glue://features.momentum")]:::table
  d14[("glue://market.ticks")]:::table
  d15[("glue://market.vwap")]:::table
  d16[("glue://market.vwap_daily")]:::table
  d17{{"https://api.pricevendor.com/v2/eod/2024-01-02"}}:::api
  d18{{"https://api.pricevendor.com/v2/eod/#123;day#125;"}}:::api
  d19{{"https://calendar.exchange.io/v1/holidays"}}:::api
  d20{{"https://md.exchange-feed.io/v1/quotes/#123;symbol#125;"}}:::api
  d21>"kafka://cdc.oms.fills"]:::stream
  d22>"kafka://exec.reports.v1"]:::stream
  d23>"kinesis://md-ticks"]:::stream
  d24[\"s3://quant-archive/oms/exec.reports.v1"/]:::object_store
  d25[\"s3://quant-features/carry"/]:::object_store
  d26[\"s3://quant-features/momentum"/]:::object_store
  d27[\"s3://quant-lake/athena-results/vwap_daily.csv"/]:::object_store
  d28[\"s3://quant-lake/dagster/curated/daily_prices"/]:::object_store
  d29[\"s3://quant-lake/dms/oms/fills"/]:::object_store
  d30[\"s3://quant-lake/positions"/]:::object_store
  d31[\"s3://quant-lake/prices/2024-01-02.parquet"/]:::object_store
  d32[\"s3://quant-lake/prices/#123;day#125;.parquet"/]:::object_store
  d33[\"s3://quant-lake/reports/daily_pnl/latest.parquet"/]:::object_store
  d34[\"s3://quant-lake/risk/exposure_usd"/]:::object_store
  d35[\"s3://quant-lake/signals/momentum.parquet"/]:::object_store
  d36[\"s3://quant-lake/ticks"/]:::object_store
  d37[\"s3://quant-lake/trades"/]:::object_store
  d38[\"s3://quant-reports/vwap/latest.csv"/]:::object_store
  d39[\"s3://vendor-drop/eod/latest.csv"/]:::object_store
  d40[\"s3://vendor-drop/trades/2024"/]:::object_store
  d41[("snowflake://analytics.signals.momentum")]:::table
  d42[("warehouse://exposures_v")]:::table
  d43[("warehouse://fct_positions")]:::table
  d44[("warehouse://mart.daily_pnl")]:::table
  d45[("warehouse://mart.daily_prices")]:::table
  d46[("warehouse://mart.daily_returns")]:::table
  d47[("warehouse://mart.v_desk_pnl")]:::table
  d48[("warehouse://mart.v_pnl_latest")]:::table
  d49[("warehouse://oms.exec_reports")]:::table
  d50[("warehouse://oms.fills")]:::table
  d51[("warehouse://oms.orders")]:::table
  d52[("warehouse://raw.eod_prices")]:::table
  d53[("warehouse://raw.fills")]:::table
  d54[("warehouse://raw.trades")]:::table
  d55[("warehouse://ref.desks")]:::table
  d56[("warehouse://ref.fx_rates")]:::table
  d57[("warehouse://ref.instruments")]:::table
  d58[("warehouse://risk.exposures")]:::table
  d59[("warehouse://risk.var_inputs")]:::table
  d60[("warehouse://staging.prices")]:::table
  d61[("warehouse://stg_fills")]:::table
  d62[("warehouse://ticks.quotes")]:::table
  d63[("warehouse://ticks.quotes_stage")]:::table
  d0 -->|"bigquery.tf"| d1
  d3 -->|"etl_prices.py"| d31
  d4 -->|"etl_prices.py"| d32
  d5 -->|"factor_model.R"| d8
  d11 -->|"ingest.yaml"| d36
  d14 -->|"ingest.yaml"| d15
  d15 -->|"vwap-refresh.RecomputeVwap"| d16
  d17 -->|"etl_prices.py"| d3
  d18 -->|"etl_prices.py"| d4
  d19 -->|"sync_drop.sh"| d7
  d20 -->|"client.ts"| d2
  d20 -->|"client.ts"| d10
  d22 -->|"streaming.yaml"| d24
  d23 -->|"ingest.yaml"| d11
  d25 -->|"main.tf"| d12
  d26 -->|"main.tf"| d13
  d27 -->|"vwap-refresh.PublishVwap"| d38
  d28 -->|"research.momentum"| d41
  d30 -->|"Exposure.scala"| d34
  d35 -->|"signals.ipynb"| d9
  d36 -->|"ingest.yaml"| d14
  d37 -->|"spark_risk.py"| d42
  d37 -->|"spark_risk.py"| d58
  d39 -->|"sync_drop.sh"| d6
  d40 -->|"daily_pnl.sql"| d54
  d42 -->|"spark_risk.py"| d59
  d44 -->|"eod.export_report"| d33
  d44 -->|"mart.sql"| d47
  d44 -->|"daily_pnl.sql"| d48
  d45 -->|"spark_risk.py"| d42
  d45 -->|"spark_risk.py"| d58
  d46 -->|"factor_model.R"| d8
  d49 -->|"OrderRepository.java"| d50
  d50 -->|"streaming.yaml"| d21
  d50 -->|"ingest.yaml"| d29
  d50 -->|"eod.stage_fills"| d53
  d50 -->|"stg_fills.sql"| d61
  d51 -->|"stg_fills.sql"| d61
  d52 -->|"sync_drop.sh"| d60
  d54 -->|"daily_pnl.sql"| d44
  d55 -->|"daily_pnl.sql"| d44
  d56 -->|"Exposure.scala"| d34
  d57 -->|"etl_prices.py"| d3
  d57 -->|"etl_prices.py"| d4
  d60 -->|"etl_prices.py"| d45
  d61 -->|"fct_positions.sql"| d43
  d63 -->|"client.ts"| d62
```

### Data sources by kind

- **api**: 9
- **database**: 11
- **file**: 10
- **market_data**: 3
- **object_store**: 24
- **stream**: 7
- **table**: 34

### Inventory

| Dataset | Kind | Modes | Where | Confidence |
|---|---|---|---|---:|
| `endpoint://internal/api/quotes` | api | write | services/marketdata/client.ts:12 | 0.90 |
| `https://api.pricevendor.com/v2/eod/2024-01-02` | api | read | pipelines/etl_prices.py:41 | 0.60 |
| `https://api.pricevendor.com/v2/eod/{day}` | api | read | pipelines/etl_prices.py:17 | 0.60 |
| `https://calendar.exchange.io/v1/holidays` | api | read | scripts/sync_drop.sh:5 | 0.90 |
| `https://fx.rates-provider.com/latest` | api | read | services/positions/main.go:13 | 0.90 |
| `https://md.exchange-feed.io/` | api | reference | services/marketdata/client.ts:5 | 0.90 |
| `https://md.exchange-feed.io/v1/quotes/{symbol}` | api | read | services/marketdata/client.ts:9 | 0.90 |
| `https://positions.quant.internal/api/orders` | api | reference | api/openapi.yaml:20 | 0.90 |
| `https://positions.quant.internal/api/positions/{account}` | api | reference | api/openapi.yaml:8 | 0.90 |
| `bigquery://research_prod` | database | reference | infra/bigquery.tf:5 | 0.90 |
| `database://pg.research.internal` | database | reference | research/factor_model.R:4 | 0.90 |
| `postgres://oms-db.prod:5432/oms` | database | reference | config/application.yml:3 | 0.90 |
| `postgres://pg.research.internal:5432/research` | database | reference | pipelines/etl_prices.py:13 | 0.90 |
| `postgres://pos-db:5432/positions` | database | reference | services/positions/main.go:10 | 0.90 |
| `postgres://research` | database | reference | infra/main.tf:5 | 0.90 |
| `postgres://ts-db:5432/ticks` | database | reference | services/marketdata/client.ts:6 | 0.90 |
| `postgres://warehouse` | database | reference | docker-compose.yml:3 | 0.90 |
| `postgres://warehouse.internal:5439/analytics` | database | reference | config/.env:1 | 0.90 |
| `redis://cache` | database | reference | docker-compose.yml:5 | 0.90 |
| `redis://cache.internal:6379/0` | database | reference | config/.env:2 | 0.90 |
| `file:///etc/oms/venues.csv` | file | read | services/oms/src/OrderRepository.java:22 | 0.90 |
| `file:///var/data/positions_snapshot.csv` | file | write | services/positions/main.go:15 | 0.90 |
| `file://data/curated/prices/2024-01-02.parquet` | file | read, write | pipelines/etl_prices.py:41 | 0.60 |
| `file://data/curated/prices/{day}.parquet` | file | read, write | pipelines/etl_prices.py:33 | 0.60 |
| `file://data/factors/fama_french.csv` | file | read | research/factor_model.R:6 | 0.90 |
| `file://data/raw/eod_latest.csv` | file | write | scripts/sync_drop.sh:3 | 0.90 |
| `file://data/raw/holidays.json` | file | write | scripts/sync_drop.sh:5 | 0.90 |
| `file://output/factor_exposures.csv` | file | write | research/factor_model.R:8 | 0.90 |
| `file://output/signals_review.csv` | file | write | notebooks/signals.ipynb:7 | 0.90 |
| `file://snapshots/{symbol}.json` | file | write | services/marketdata/client.ts:11 | 0.60 |
| `quantmod://AAPL` | market_data | read | research/factor_model.R:7 | 0.90 |
| `yfinance://QQQ` | market_data | read | pipelines/etl_prices.py:26 | 0.90 |
| `yfinance://SPY` | market_data | read | pipelines/etl_prices.py:26 | 0.90 |
| `s3://quant-archive/oms` | object_store | reference | config/application.yml:12 | 0.90 |
| `s3://quant-archive/oms/exec.reports.v1` | object_store | write | infra/streaming.yaml:9 | 0.90 |
| `s3://quant-features/` | object_store | reference | infra/modules/feature_store/main.tf:11 | 0.90 |
| `s3://quant-features/carry` | object_store | read | infra/modules/feature_store/main.tf:15 | 0.90 |
| `s3://quant-features/momentum` | object_store | read | infra/modules/feature_store/main.tf:15 | 0.90 |
| `s3://quant-lake/` | object_store | reference | config/application.yml:11 | 0.90 |
| `s3://quant-lake/athena-results/vwap_daily.csv` | object_store | read | infra/ingest.yaml:46 | 0.90 |
| `s3://quant-lake/dagster/curated/daily_prices` | object_store | read, write | research/assets.py:8 | 0.90 |
| `s3://quant-lake/dms` | object_store | reference | infra/ingest.yaml:57 | 0.90 |
| `s3://quant-lake/dms/oms/fills` | object_store | write | infra/ingest.yaml:63 | 0.90 |
| `s3://quant-lake/positions` | object_store | read | risk/Exposure.scala:3 | 0.90 |
| `s3://quant-lake/prices/2024-01-02.parquet` | object_store | write | pipelines/etl_prices.py:41 | 0.60 |
| `s3://quant-lake/prices/latest.parquet` | object_store | read | research/assets.py:9 | 0.90 |
| `s3://quant-lake/prices/{day}.parquet` | object_store | write | pipelines/etl_prices.py:35 | 0.60 |
| `s3://quant-lake/reports/daily_pnl` | object_store | write, reference | dags/eod_pipeline.py:11 | 0.90 |
| `s3://quant-lake/reports/daily_pnl/latest.parquet` | object_store | write | dags/eod_pipeline.py:16 | 0.90 |
| `s3://quant-lake/risk/exposure_usd` | object_store | write | risk/Exposure.scala:6 | 0.90 |
| `s3://quant-lake/signals/momentum.parquet` | object_store | read | notebooks/signals.ipynb:2 | 0.90 |
| `s3://quant-lake/signals/momentum_dagster.parquet` | object_store | write | research/assets.py:20 | 0.90 |
| `s3://quant-lake/ticks` | object_store | read, write | infra/ingest.yaml:10 | 0.90 |
| `s3://quant-lake/trades` | object_store | read | pipelines/spark_risk.py:5 | 0.90 |
| `s3://quant-reports/vwap/latest.csv` | object_store | write | infra/ingest.yaml:46 | 0.90 |
| `s3://vendor-drop/eod/latest.csv` | object_store | read | scripts/sync_drop.sh:3 | 0.90 |
| `s3://vendor-drop/trades/2024` | object_store | read | sql/daily_pnl.sql:16 | 0.90 |
| `firehose://md-ticks-to-lake` | stream | read, write, reference | infra/ingest.yaml:10 | 0.90 |
| `kafka://broker` | stream | reference | docker-compose.yml:7 | 0.90 |
| `kafka://cdc.oms.fills` | stream | write | infra/streaming.yaml:24 | 0.90 |
| `kafka://exec.reports.v1` | stream | read, reference | config/application.yml:8 | 0.90 |
| `kafka://orders.accepted.v1` | stream | write | config/application.yml:9 | 0.90 |
| `kafka://quant-events` | stream | reference | infra/main.tf:10 | 0.90 |
| `kinesis://md-ticks` | stream | read, reference | infra/ingest.yaml:5 | 0.90 |
| `bigquery://research_prod.signals` | table | read, reference | infra/bigquery.tf:9 | 0.90 |
| `bigquery://research_prod.top_signals` | table | write, reference | infra/bigquery.tf:19 | 0.90 |
| `glue://features.carry` | table | write, reference | infra/modules/feature_store/main.tf:15 | 0.90 |
| `glue://features.momentum` | table | write, reference | infra/modules/feature_store/main.tf:15 | 0.90 |
| `glue://market.ticks` | table | read, write, reference | infra/ingest.yaml:20 | 0.90 |
| `glue://market.vwap` | table | read, write | infra/ingest.yaml:32 | 0.90 |
| `glue://market.vwap_daily` | table | write | infra/ingest.yaml:40 | 0.90 |
| `snowflake://analytics.signals.momentum` | table | write | research/assets.py:18 | 0.90 |
| `warehouse://exposures_v` | table | read, write | pipelines/spark_risk.py:9 | 0.90 |
| `warehouse://fct_positions` | table | write, reference | dbt/models/marts/fct_positions.sql:1 | 0.90 |
| `warehouse://mart.daily_pnl` | table | read, write, reference | dags/eod_pipeline.py:15 | 0.90 |
| `warehouse://mart.daily_prices` | table | read, write | notebooks/signals.ipynb:4 | 0.90 |
| `warehouse://mart.daily_returns` | table | read | research/factor_model.R:5 | 0.90 |
| `warehouse://mart.oms_daily` | table | write | config/application.yml:14 | 0.90 |
| `warehouse://mart.v_desk_pnl` | table | write | sql/ddl/mart.sql:8 | 0.90 |
| `warehouse://mart.v_pnl_latest` | table | write | sql/daily_pnl.sql:13 | 0.90 |
| `warehouse://oms.exec_reports` | table | read | services/oms/src/OrderRepository.java:19 | 0.90 |
| `warehouse://oms.fills` | table | read, write, reference | dags/eod_pipeline.py:20 | 0.90 |
| `warehouse://oms.orders` | table | read, reference | dbt/models/staging/sources.yml:6 | 0.90 |
| `warehouse://pos.positions` | table | read | services/positions/main.go:11 | 0.90 |
| `warehouse://raw.eod_prices` | table | read | scripts/sync_drop.sh:4 | 0.90 |
| `warehouse://raw.fills` | table | write | dags/eod_pipeline.py:20 | 0.90 |
| `warehouse://raw.trades` | table | read, write | sql/daily_pnl.sql:2 | 0.90 |
| `warehouse://ref.desks` | table | read | sql/daily_pnl.sql:2 | 0.90 |
| `warehouse://ref.fx_rates` | table | read | risk/Exposure.scala:4 | 0.90 |
| `warehouse://ref.instruments` | table | read | pipelines/etl_prices.py:22 | 0.90 |
| `warehouse://research.signals` | table | read | notebooks/signals.ipynb:4 | 0.90 |
| `warehouse://risk.exposures` | table | write | pipelines/spark_risk.py:8 | 0.90 |
| `warehouse://risk.limits` | table | read | services/oms/src/OrderRepository.java:21 | 0.90 |
| `warehouse://risk.var_inputs` | table | write | pipelines/spark_risk.py:10 | 0.90 |
| `warehouse://staging.prices` | table | read, write | pipelines/etl_prices.py:37 | 0.90 |
| `warehouse://stg_fills` | table | read, write | dbt/models/marts/fct_positions.sql:1 | 0.90 |
| `warehouse://ticks.quotes` | table | write | services/marketdata/client.ts:10 | 0.60 |
| `warehouse://ticks.quotes_stage` | table | read | services/marketdata/client.ts:10 | 0.60 |

### Lineage flows

| Source | Target | Via | Columns | Confidence |
|---|---|---|---:|---:|
| `bigquery://research_prod.signals` | `bigquery://research_prod.top_signals` | infra/bigquery.tf:24 | 4 | 0.90 |
| `file://data/curated/prices/2024-01-02.parquet` | `s3://quant-lake/prices/2024-01-02.parquet` | pipelines/etl_prices.py:41 | 0 | 0.60 |
| `file://data/curated/prices/{day}.parquet` | `s3://quant-lake/prices/{day}.parquet` | pipelines/etl_prices.py:35 | 0 | 0.60 |
| `file://data/factors/fama_french.csv` | `file://output/factor_exposures.csv` | research/factor_model.R:8 | 0 | 0.90 |
| `firehose://md-ticks-to-lake` | `s3://quant-lake/ticks` | infra/ingest.yaml:10 | 0 | 0.90 |
| `glue://market.ticks` | `glue://market.vwap` | infra/ingest.yaml:32 | 4 | 0.90 |
| `glue://market.vwap` | `glue://market.vwap_daily` | infra/ingest.yaml:40 | 2 | 0.90 |
| `https://api.pricevendor.com/v2/eod/2024-01-02` | `file://data/curated/prices/2024-01-02.parquet` | pipelines/etl_prices.py:41 | 0 | 0.60 |
| `https://api.pricevendor.com/v2/eod/{day}` | `file://data/curated/prices/{day}.parquet` | pipelines/etl_prices.py:33 | 0 | 0.60 |
| `https://calendar.exchange.io/v1/holidays` | `file://data/raw/holidays.json` | scripts/sync_drop.sh:5 | 0 | 0.90 |
| `https://md.exchange-feed.io/v1/quotes/{symbol}` | `endpoint://internal/api/quotes` | services/marketdata/client.ts:12 | 0 | 0.90 |
| `https://md.exchange-feed.io/v1/quotes/{symbol}` | `file://snapshots/{symbol}.json` | services/marketdata/client.ts:11 | 0 | 0.60 |
| `kafka://exec.reports.v1` | `s3://quant-archive/oms/exec.reports.v1` | infra/streaming.yaml:9 | 0 | 0.90 |
| `kinesis://md-ticks` | `firehose://md-ticks-to-lake` | infra/ingest.yaml:10 | 0 | 0.90 |
| `s3://quant-features/carry` | `glue://features.carry` | infra/modules/feature_store/main.tf:15 | 0 | 0.90 |
| `s3://quant-features/momentum` | `glue://features.momentum` | infra/modules/feature_store/main.tf:15 | 0 | 0.90 |
| `s3://quant-lake/athena-results/vwap_daily.csv` | `s3://quant-reports/vwap/latest.csv` | infra/ingest.yaml:46 | 0 | 0.90 |
| `s3://quant-lake/dagster/curated/daily_prices` | `snowflake://analytics.signals.momentum` | research/assets.py:18 | 0 | 0.60 |
| `s3://quant-lake/positions` | `s3://quant-lake/risk/exposure_usd` | risk/Exposure.scala:6 | 0 | 0.90 |
| `s3://quant-lake/signals/momentum.parquet` | `file://output/signals_review.csv` | notebooks/signals.ipynb:7 | 0 | 0.90 |
| `s3://quant-lake/ticks` | `glue://market.ticks` | infra/ingest.yaml:20 | 0 | 0.90 |
| `s3://quant-lake/trades` | `warehouse://exposures_v` | pipelines/spark_risk.py:9 | 0 | 0.90 |
| `s3://quant-lake/trades` | `warehouse://risk.exposures` | pipelines/spark_risk.py:8 | 0 | 0.90 |
| `s3://vendor-drop/eod/latest.csv` | `file://data/raw/eod_latest.csv` | scripts/sync_drop.sh:3 | 0 | 0.90 |
| `s3://vendor-drop/trades/2024` | `warehouse://raw.trades` | sql/daily_pnl.sql:16 | 0 | 0.90 |
| `warehouse://exposures_v` | `warehouse://risk.var_inputs` | pipelines/spark_risk.py:10 | 2 | 0.90 |
| `warehouse://mart.daily_pnl` | `s3://quant-lake/reports/daily_pnl/latest.parquet` | dags/eod_pipeline.py:16 | 0 | 0.90 |
| `warehouse://mart.daily_pnl` | `warehouse://mart.v_desk_pnl` | sql/ddl/mart.sql:8 | 4 | 0.90 |
| `warehouse://mart.daily_pnl` | `warehouse://mart.v_pnl_latest` | sql/daily_pnl.sql:13 | 3 | 0.90 |
| `warehouse://mart.daily_prices` | `warehouse://exposures_v` | pipelines/spark_risk.py:9 | 0 | 0.90 |
| `warehouse://mart.daily_prices` | `warehouse://risk.exposures` | pipelines/spark_risk.py:8 | 0 | 0.90 |
| `warehouse://mart.daily_returns` | `file://output/factor_exposures.csv` | research/factor_model.R:8 | 0 | 0.90 |
| `warehouse://oms.exec_reports` | `warehouse://oms.fills` | services/oms/src/OrderRepository.java:19 | 4 | 0.90 |
| `warehouse://oms.fills` | `kafka://cdc.oms.fills` | infra/streaming.yaml:24 | 0 | 0.90 |
| `warehouse://oms.fills` | `s3://quant-lake/dms/oms/fills` | infra/ingest.yaml:63 | 0 | 0.90 |
| `warehouse://oms.fills` | `warehouse://raw.fills` | dags/eod_pipeline.py:20 | 1 | 0.90 |
| `warehouse://oms.fills` | `warehouse://stg_fills` | dbt/models/staging/stg_fills.sql:1 | 5 | 0.90 |
| `warehouse://oms.orders` | `warehouse://stg_fills` | dbt/models/staging/stg_fills.sql:1 | 2 | 0.90 |
| `warehouse://raw.eod_prices` | `warehouse://staging.prices` | scripts/sync_drop.sh:4 | 0 | 0.90 |
| `warehouse://raw.trades` | `warehouse://mart.daily_pnl` | sql/daily_pnl.sql:2 | 6 | 0.90 |
| `warehouse://ref.desks` | `warehouse://mart.daily_pnl` | sql/daily_pnl.sql:2 | 3 | 0.90 |
| `warehouse://ref.fx_rates` | `s3://quant-lake/risk/exposure_usd` | risk/Exposure.scala:6 | 0 | 0.90 |
| `warehouse://ref.instruments` | `file://data/curated/prices/2024-01-02.parquet` | pipelines/etl_prices.py:41 | 0 | 0.60 |
| `warehouse://ref.instruments` | `file://data/curated/prices/{day}.parquet` | pipelines/etl_prices.py:33 | 0 | 0.60 |
| `warehouse://staging.prices` | `warehouse://mart.daily_prices` | pipelines/etl_prices.py:37 | 1 | 0.90 |
| `warehouse://stg_fills` | `warehouse://fct_positions` | dbt/models/marts/fct_positions.sql:1 | 5 | 0.90 |
| `warehouse://ticks.quotes_stage` | `warehouse://ticks.quotes` | services/marketdata/client.ts:10 | 3 | 0.60 |
