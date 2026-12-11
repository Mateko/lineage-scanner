# Example: lineage of the bundled sample repository

Generated with:

```bash
lineage-scan scan tests/fixtures/sample_repo -f mermaid -f markdown --min-confidence 0.6
```

The sample repository mixes Python (pandas, Spark, boto3, yfinance), SQL, dbt, Java (JDBC, Kafka), TypeScript,
Go, Scala, R, a Jupyter notebook, YAML/.env configuration, OpenAPI, Terraform, shell and docker-compose.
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
  d1[/"file://data/curated/prices/#123;day#125;.parquet"/]:::file
  d2[/"file://data/factors/fama_french.csv"/]:::file
  d3[/"file://data/raw/eod_latest.csv"/]:::file
  d4[/"file://data/raw/holidays.json"/]:::file
  d5[/"file://output/factor_exposures.csv"/]:::file
  d6[/"file://output/signals_review.csv"/]:::file
  d7[/"file://snapshots/#123;symbol#125;.json"/]:::file
  d8{{"https://api.pricevendor.com/v2/eod/#123;day#125;"}}:::api
  d9{{"https://calendar.exchange.io/v1/holidays"}}:::api
  d10{{"https://md.exchange-feed.io/v1/quotes/#123;symbol#125;"}}:::api
  d11[\"s3://quant-lake/positions"/]:::object_store
  d12[\"s3://quant-lake/prices/#123;day#125;.parquet"/]:::object_store
  d13[\"s3://quant-lake/risk/exposure_usd"/]:::object_store
  d14[\"s3://quant-lake/signals/momentum.parquet"/]:::object_store
  d15[\"s3://quant-lake/trades"/]:::object_store
  d16[\"s3://vendor-drop/eod/latest.csv"/]:::object_store
  d17[\"s3://vendor-drop/trades/2024"/]:::object_store
  d18[("warehouse://exposures_v")]:::table
  d19[("warehouse://fct_positions")]:::table
  d20[("warehouse://mart.daily_pnl")]:::table
  d21[("warehouse://mart.daily_prices")]:::table
  d22[("warehouse://mart.daily_returns")]:::table
  d23[("warehouse://mart.v_desk_pnl")]:::table
  d24[("warehouse://mart.v_pnl_latest")]:::table
  d25[("warehouse://oms.exec_reports")]:::table
  d26[("warehouse://oms.fills")]:::table
  d27[("warehouse://oms.orders")]:::table
  d28[("warehouse://raw.eod_prices")]:::table
  d29[("warehouse://raw.trades")]:::table
  d30[("warehouse://ref.desks")]:::table
  d31[("warehouse://ref.fx_rates")]:::table
  d32[("warehouse://ref.instruments")]:::table
  d33[("warehouse://risk.exposures")]:::table
  d34[("warehouse://risk.var_inputs")]:::table
  d35[("warehouse://staging.prices")]:::table
  d36[("warehouse://stg_fills")]:::table
  d37[("warehouse://ticks.quotes")]:::table
  d38[("warehouse://ticks.quotes_stage")]:::table
  d1 -->|"etl_prices.py"| d12
  d2 -->|"factor_model.R"| d5
  d8 -->|"etl_prices.py"| d1
  d9 -->|"sync_drop.sh"| d4
  d10 -->|"client.ts"| d0
  d10 -->|"client.ts"| d7
  d11 -->|"Exposure.scala"| d13
  d14 -->|"signals.ipynb"| d6
  d15 -->|"spark_risk.py"| d18
  d15 -->|"spark_risk.py"| d33
  d16 -->|"sync_drop.sh"| d3
  d17 -->|"daily_pnl.sql"| d29
  d18 -->|"spark_risk.py"| d34
  d20 -->|"mart.sql"| d23
  d20 -->|"daily_pnl.sql"| d24
  d21 -->|"spark_risk.py"| d18
  d21 -->|"spark_risk.py"| d33
  d22 -->|"factor_model.R"| d5
  d25 -->|"OrderRepository.java"| d26
  d26 -->|"stg_fills.sql"| d36
  d27 -->|"stg_fills.sql"| d36
  d28 -->|"sync_drop.sh"| d35
  d29 -->|"daily_pnl.sql"| d20
  d30 -->|"daily_pnl.sql"| d20
  d31 -->|"Exposure.scala"| d13
  d32 -->|"etl_prices.py"| d1
  d35 -->|"etl_prices.py"| d21
  d36 -->|"fct_positions.sql"| d19
  d38 -->|"client.ts"| d37
```

### Data sources by kind

- **api**: 8
- **database**: 10
- **file**: 9
- **market_data**: 3
- **object_store**: 10
- **stream**: 4
- **table**: 25

### Inventory

| Dataset | Kind | Modes | Where | Confidence |
|---|---|---|---|---:|
| `endpoint://internal/api/quotes` | api | write | services/marketdata/client.ts:12 | 0.90 |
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
| `s3://quant-lake/` | object_store | reference | config/application.yml:11 | 0.90 |
| `s3://quant-lake/positions` | object_store | read | risk/Exposure.scala:3 | 0.90 |
| `s3://quant-lake/prices/latest.parquet` | object_store | read | services/positions/main.go:17 | 0.90 |
| `s3://quant-lake/prices/{day}.parquet` | object_store | write | pipelines/etl_prices.py:35 | 0.60 |
| `s3://quant-lake/risk/exposure_usd` | object_store | write | risk/Exposure.scala:6 | 0.90 |
| `s3://quant-lake/signals/momentum.parquet` | object_store | read | notebooks/signals.ipynb:2 | 0.90 |
| `s3://quant-lake/trades` | object_store | read | pipelines/spark_risk.py:5 | 0.90 |
| `s3://vendor-drop/eod/latest.csv` | object_store | read | scripts/sync_drop.sh:3 | 0.90 |
| `s3://vendor-drop/trades/2024` | object_store | read | sql/daily_pnl.sql:16 | 0.90 |
| `kafka://broker` | stream | reference | docker-compose.yml:7 | 0.90 |
| `kafka://exec.reports.v1` | stream | read | config/application.yml:8 | 0.90 |
| `kafka://orders.accepted.v1` | stream | write | config/application.yml:9 | 0.90 |
| `kafka://quant-events` | stream | reference | infra/main.tf:9 | 0.90 |
| `warehouse://exposures_v` | table | read, write | pipelines/spark_risk.py:9 | 0.90 |
| `warehouse://fct_positions` | table | write, reference | dbt/models/marts/fct_positions.sql:1 | 0.90 |
| `warehouse://mart.daily_pnl` | table | read, write, reference | sql/daily_pnl.sql:2 | 0.90 |
| `warehouse://mart.daily_prices` | table | read, write | notebooks/signals.ipynb:4 | 0.90 |
| `warehouse://mart.daily_returns` | table | read | research/factor_model.R:5 | 0.90 |
| `warehouse://mart.oms_daily` | table | write | config/application.yml:14 | 0.90 |
| `warehouse://mart.v_desk_pnl` | table | write | sql/ddl/mart.sql:8 | 0.90 |
| `warehouse://mart.v_pnl_latest` | table | write | sql/daily_pnl.sql:13 | 0.90 |
| `warehouse://oms.exec_reports` | table | read | services/oms/src/OrderRepository.java:19 | 0.90 |
| `warehouse://oms.fills` | table | read, write, reference | dbt/models/staging/sources.yml:7 | 0.90 |
| `warehouse://oms.orders` | table | read, reference | dbt/models/staging/sources.yml:6 | 0.90 |
| `warehouse://pos.positions` | table | read | services/positions/main.go:11 | 0.90 |
| `warehouse://raw.eod_prices` | table | read | scripts/sync_drop.sh:4 | 0.90 |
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
| `file://data/curated/prices/{day}.parquet` | `s3://quant-lake/prices/{day}.parquet` | pipelines/etl_prices.py:35 | 0 | 0.60 |
| `file://data/factors/fama_french.csv` | `file://output/factor_exposures.csv` | research/factor_model.R:8 | 0 | 0.90 |
| `https://api.pricevendor.com/v2/eod/{day}` | `file://data/curated/prices/{day}.parquet` | pipelines/etl_prices.py:33 | 0 | 0.60 |
| `https://calendar.exchange.io/v1/holidays` | `file://data/raw/holidays.json` | scripts/sync_drop.sh:5 | 0 | 0.90 |
| `https://md.exchange-feed.io/v1/quotes/{symbol}` | `endpoint://internal/api/quotes` | services/marketdata/client.ts:12 | 0 | 0.90 |
| `https://md.exchange-feed.io/v1/quotes/{symbol}` | `file://snapshots/{symbol}.json` | services/marketdata/client.ts:11 | 0 | 0.60 |
| `s3://quant-lake/positions` | `s3://quant-lake/risk/exposure_usd` | risk/Exposure.scala:6 | 0 | 0.90 |
| `s3://quant-lake/signals/momentum.parquet` | `file://output/signals_review.csv` | notebooks/signals.ipynb:7 | 0 | 0.90 |
| `s3://quant-lake/trades` | `warehouse://exposures_v` | pipelines/spark_risk.py:9 | 0 | 0.90 |
| `s3://quant-lake/trades` | `warehouse://risk.exposures` | pipelines/spark_risk.py:8 | 0 | 0.90 |
| `s3://vendor-drop/eod/latest.csv` | `file://data/raw/eod_latest.csv` | scripts/sync_drop.sh:3 | 0 | 0.90 |
| `s3://vendor-drop/trades/2024` | `warehouse://raw.trades` | sql/daily_pnl.sql:16 | 0 | 0.90 |
| `warehouse://exposures_v` | `warehouse://risk.var_inputs` | pipelines/spark_risk.py:10 | 2 | 0.90 |
| `warehouse://mart.daily_pnl` | `warehouse://mart.v_desk_pnl` | sql/ddl/mart.sql:8 | 4 | 0.90 |
| `warehouse://mart.daily_pnl` | `warehouse://mart.v_pnl_latest` | sql/daily_pnl.sql:13 | 3 | 0.90 |
| `warehouse://mart.daily_prices` | `warehouse://exposures_v` | pipelines/spark_risk.py:9 | 0 | 0.90 |
| `warehouse://mart.daily_prices` | `warehouse://risk.exposures` | pipelines/spark_risk.py:8 | 0 | 0.90 |
| `warehouse://mart.daily_returns` | `file://output/factor_exposures.csv` | research/factor_model.R:8 | 0 | 0.90 |
| `warehouse://oms.exec_reports` | `warehouse://oms.fills` | services/oms/src/OrderRepository.java:19 | 4 | 0.90 |
| `warehouse://oms.fills` | `warehouse://stg_fills` | dbt/models/staging/stg_fills.sql:1 | 5 | 0.90 |
| `warehouse://oms.orders` | `warehouse://stg_fills` | dbt/models/staging/stg_fills.sql:1 | 2 | 0.90 |
| `warehouse://raw.eod_prices` | `warehouse://staging.prices` | scripts/sync_drop.sh:4 | 0 | 0.90 |
| `warehouse://raw.trades` | `warehouse://mart.daily_pnl` | sql/daily_pnl.sql:2 | 6 | 0.90 |
| `warehouse://ref.desks` | `warehouse://mart.daily_pnl` | sql/daily_pnl.sql:2 | 3 | 0.90 |
| `warehouse://ref.fx_rates` | `s3://quant-lake/risk/exposure_usd` | risk/Exposure.scala:6 | 0 | 0.90 |
| `warehouse://ref.instruments` | `file://data/curated/prices/{day}.parquet` | pipelines/etl_prices.py:33 | 0 | 0.60 |
| `warehouse://staging.prices` | `warehouse://mart.daily_prices` | pipelines/etl_prices.py:37 | 1 | 0.90 |
| `warehouse://stg_fills` | `warehouse://fct_positions` | dbt/models/marts/fct_positions.sql:1 | 5 | 0.90 |
| `warehouse://ticks.quotes_stage` | `warehouse://ticks.quotes` | services/marketdata/client.ts:10 | 3 | 0.60 |
