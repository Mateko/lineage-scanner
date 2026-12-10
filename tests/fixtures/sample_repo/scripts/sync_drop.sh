#!/usr/bin/env bash
set -euo pipefail
aws s3 cp s3://vendor-drop/eod/latest.csv data/raw/eod_latest.csv
psql "$WAREHOUSE_URL" -c "INSERT INTO staging.prices SELECT * FROM raw.eod_prices"
curl -sS -o data/raw/holidays.json https://calendar.exchange.io/v1/holidays
