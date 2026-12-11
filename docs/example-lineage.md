# Example: lineage of the bundled sample repository

Generated with:

```bash
lineage-scan scan tests/fixtures/sample_repo -f mermaid -f markdown --min-confidence 0.6
```

The sample repository mixes Python (pandas, Spark, boto3, yfinance), SQL, dbt, Java (JDBC, Kafka), TypeScript,
Go, Scala, R, a Jupyter notebook, YAML/.env configuration, OpenAPI, Terraform, shell, docker-compose, an
Airflow DAG, a CloudFormation / SAM template and Strimzi Kafka Connect resources (Debezium CDC, S3 sink).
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
  d0{{"endpoint://internal/api/quotes"}}:::api
  d1[/"file://data/curated/prices/2024-01-02.parquet"/]:::file
  d2[/"file://data/curated/prices/#123;day#125;.parquet"/]:::file
  d3[/"file://data/factors/fama_french.csv"/]:::file
  d4[/"file://data/raw/eod_latest.csv"/]:::file
  d5[/"file://data/raw/holidays.json"/]:::file
  d6[/"file://output/factor_exposures.csv"/]:::file
  d7[/"file://output/signals_review.csv"/]:::file
  d8[/"file://snapshots/#123;symbol#125;.json"/]:::file
  d9>"firehose://md-ticks-to-lake"]:::stream
  d10[("glue://market.ticks")]:::table
  d11[("glue://market.vwap")]:::table
  d12{{"https://api.pricevendor.com/v2/eod/2024-01-02"}}:::api
  d13{{"https://api.pricevendor.com/v2/eod/#123;day#125;"}}:::api
  d14{{"https://calendar.exchange.io/v1/holidays"}}:::api
  d15{{"https://md.exchange-feed.io/v1/quotes/#123;symbol#125;"}}:::api
  d16>"kafka://cdc.oms.fills"]:::stream
  d17>"kafka://exec.reports.v1"]:::stream
  d18>"kinesis://md-ticks"]:::stream
  d19[\"s3://quant-archive/oms/exec.reports.v1"/]:::object_store
  d20[\"s3://quant-lake/positions"/]:::object_store
  d21[\"s3://quant-lake/prices/2024-01-02.parquet"/]:::object_store
  d22[\"s3://quant-lake/prices/#123;day#125;.parquet"/]:::object_store
  d23[\"s3://quant-lake/reports/daily_pnl/latest.parquet"/]:::object_store
  d24[\"s3://quant-lake/risk/exposure_usd"/]:::object_store
  d25[\"s3://quant-lake/signals/momentum.parquet"/]:::object_store
  d26[\"s3://quant-lake/ticks"/]:::object_store
  d27[\"s3://quant-lake/trades"/]:::object_store
  d28[\"s3://vendor-drop/eod/latest.csv"/]:::object_store
  d29[\"s3://vendor-drop/trades/2024"/]:::object_store
  d30[("warehouse://exposures_v")]:::table
  d31[("warehouse://fct_positions")]:::table
  d32[("warehouse://mart.daily_pnl")]:::table
  d33[("warehouse://mart.daily_prices")]:::table
  d34[("warehouse://mart.daily_returns")]:::table
  d35[("warehouse://mart.v_desk_pnl")]:::table
  d36[("warehouse://mart.v_pnl_latest")]:::table
  d37[("warehouse://oms.exec_reports")]:::table
  d38[("warehouse://oms.fills")]:::table
  d39[("warehouse://oms.orders")]:::table
  d40[("warehouse://raw.eod_prices")]:::table
  d41[("warehouse://raw.fills")]:::table
  d42[("warehouse://raw.trades")]:::table
  d43[("warehouse://ref.desks")]:::table
  d44[("warehouse://ref.fx_rates")]:::table
  d45[("warehouse://ref.instruments")]:::table
  d46[("warehouse://risk.exposures")]:::table
  d47[("warehouse://risk.var_inputs")]:::table
  d48[("warehouse://staging.prices")]:::table
  d49[("warehouse://stg_fills")]:::table
  d50[("warehouse://ticks.quotes")]:::table
  d51[("warehouse://ticks.quotes_stage")]:::table
  d1 -->|"etl_prices.py"| d21
  d2 -->|"etl_prices.py"| d22
  d3 -->|"factor_model.R"| d6
  d9 -->|"ingest.yaml"| d26
  d10 -->|"ingest.yaml"| d11
  d12 -->|"etl_prices.py"| d1
  d13 -->|"etl_prices.py"| d2
  d14 -->|"sync_drop.sh"| d5
  d15 -->|"client.ts"| d0
  d15 -->|"client.ts"| d8
  d17 -->|"streaming.yaml"| d19
  d18 -->|"ingest.yaml"| d9
  d20 -->|"Exposure.scala"| d24
  d25 -->|"signals.ipynb"| d7
  d26 -->|"ingest.yaml"| d10
  d27 -->|"spark_risk.py"| d30
  d27 -->|"spark_risk.py"| d46
  d28 -->|"sync_drop.sh"| d4
  d29 -->|"daily_pnl.sql"| d42
  d30 -->|"spark_risk.py"| d47
  d32 -->|"eod.export_report"| d23
  d32 -->|"mart.sql"| d35
  d32 -->|"daily_pnl.sql"| d36
  d33 -->|"spark_risk.py"| d30
  d33 -->|"spark_risk.py"| d46
  d34 -->|"factor_model.R"| d6
  d37 -->|"OrderRepository.java"| d38
  d38 -->|"streaming.yaml"| d16
  d38 -->|"eod.stage_fills"| d41
  d38 -->|"stg_fills.sql"| d49
  d39 -->|"stg_fills.sql"| d49
  d40 -->|"sync_drop.sh"| d48
  d42 -->|"daily_pnl.sql"| d32
  d43 -->|"daily_pnl.sql"| d32
  d44 -->|"Exposure.scala"| d24
  d45 -->|"etl_prices.py"| d1
  d45 -->|"etl_prices.py"| d2
  d48 -->|"etl_prices.py"| d33
  d49 -->|"fct_positions.sql"| d31
  d51 -->|"client.ts"| d50
```

### Data sources by kind

- **api**: 9
- **database**: 10
- **file**: 10
- **market_data**: 3
- **object_store**: 15
- **stream**: 7
- **table**: 28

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
| `https://positions.quant.internal/api/orders` | api | reference | api/openapi.yaml:11 | 0.90 |
| `https://positions.quant.internal/api/positions/{account}` | api | reference | api/openapi.yaml:8 | 0.90 |
| `database://pg.research.internal` | database | reference | research/factor_model.R:4 | 0.90 |
| `postgres://oms-db.prod:5432/oms` | database | reference | config/application.yml:3 | 0.90 |
| `postgres://pg.research.internal:5432/research` | database | reference | pipelines/etl_prices.py:13 | 0.90 |
| `postgres://pos-db:5432/positions` | database | reference | services/positions/main.go:10 | 0.90 |
| `postgres://research` | database | reference | infra/main.tf:4 | 0.90 |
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
| `s3://quant-lake/` | object_store | reference | config/application.yml:11 | 0.90 |
| `s3://quant-lake/positions` | object_store | read | risk/Exposure.scala:3 | 0.90 |
| `s3://quant-lake/prices/2024-01-02.parquet` | object_store | write | pipelines/etl_prices.py:41 | 0.60 |
| `s3://quant-lake/prices/latest.parquet` | object_store | read | services/positions/main.go:17 | 0.90 |
| `s3://quant-lake/prices/{day}.parquet` | object_store | write | pipelines/etl_prices.py:35 | 0.60 |
| `s3://quant-lake/reports/daily_pnl` | object_store | write, reference | dags/eod_pipeline.py:11 | 0.90 |
| `s3://quant-lake/reports/daily_pnl/latest.parquet` | object_store | write | dags/eod_pipeline.py:16 | 0.90 |
| `s3://quant-lake/risk/exposure_usd` | object_store | write | risk/Exposure.scala:6 | 0.90 |
| `s3://quant-lake/signals/momentum.parquet` | object_store | read | notebooks/signals.ipynb:2 | 0.90 |
| `s3://quant-lake/ticks` | object_store | read, write | infra/ingest.yaml:10 | 0.90 |
| `s3://quant-lake/trades` | object_store | read | pipelines/spark_risk.py:5 | 0.90 |
| `s3://vendor-drop/eod/latest.csv` | object_store | read | scripts/sync_drop.sh:3 | 0.90 |
| `s3://vendor-drop/trades/2024` | object_store | read | sql/daily_pnl.sql:16 | 0.90 |
| `firehose://md-ticks-to-lake` | stream | read, write, reference | infra/ingest.yaml:10 | 0.90 |
| `kafka://broker` | stream | reference | docker-compose.yml:7 | 0.90 |
| `kafka://cdc.oms.fills` | stream | write | infra/streaming.yaml:24 | 0.90 |
| `kafka://exec.reports.v1` | stream | read, reference | config/application.yml:8 | 0.90 |
| `kafka://orders.accepted.v1` | stream | write | config/application.yml:9 | 0.90 |
| `kafka://quant-events` | stream | reference | infra/main.tf:9 | 0.90 |
| `kinesis://md-ticks` | stream | read, reference | infra/ingest.yaml:5 | 0.90 |
| `glue://market.ticks` | table | read, write, reference | infra/ingest.yaml:20 | 0.90 |
| `glue://market.vwap` | table | write | infra/ingest.yaml:32 | 0.90 |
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
| `file://data/curated/prices/2024-01-02.parquet` | `s3://quant-lake/prices/2024-01-02.parquet` | pipelines/etl_prices.py:41 | 0 | 0.60 |
| `file://data/curated/prices/{day}.parquet` | `s3://quant-lake/prices/{day}.parquet` | pipelines/etl_prices.py:35 | 0 | 0.60 |
| `file://data/factors/fama_french.csv` | `file://output/factor_exposures.csv` | research/factor_model.R:8 | 0 | 0.90 |
| `firehose://md-ticks-to-lake` | `s3://quant-lake/ticks` | infra/ingest.yaml:10 | 0 | 0.90 |
| `glue://market.ticks` | `glue://market.vwap` | infra/ingest.yaml:32 | 4 | 0.90 |
| `https://api.pricevendor.com/v2/eod/2024-01-02` | `file://data/curated/prices/2024-01-02.parquet` | pipelines/etl_prices.py:41 | 0 | 0.60 |
| `https://api.pricevendor.com/v2/eod/{day}` | `file://data/curated/prices/{day}.parquet` | pipelines/etl_prices.py:33 | 0 | 0.60 |
| `https://calendar.exchange.io/v1/holidays` | `file://data/raw/holidays.json` | scripts/sync_drop.sh:5 | 0 | 0.90 |
| `https://md.exchange-feed.io/v1/quotes/{symbol}` | `endpoint://internal/api/quotes` | services/marketdata/client.ts:12 | 0 | 0.90 |
| `https://md.exchange-feed.io/v1/quotes/{symbol}` | `file://snapshots/{symbol}.json` | services/marketdata/client.ts:11 | 0 | 0.60 |
| `kafka://exec.reports.v1` | `s3://quant-archive/oms/exec.reports.v1` | infra/streaming.yaml:9 | 0 | 0.90 |
| `kinesis://md-ticks` | `firehose://md-ticks-to-lake` | infra/ingest.yaml:10 | 0 | 0.90 |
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
