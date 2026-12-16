"""Dagster assets of the research team: momentum signals from curated prices."""

import pandas as pd
from dagster import AssetIn, asset


@asset(key_prefix="curated", group_name="research")
def daily_prices() -> pd.DataFrame:
    return pd.read_parquet("s3://quant-lake/prices/latest.parquet")


@asset(
    group_name="research",
    ins={"prices": AssetIn(key=["curated", "daily_prices"])},
    io_manager_key="warehouse",
    metadata={"schema": "signals"},
)
def momentum(prices: pd.DataFrame) -> pd.DataFrame:
    signal = prices.pct_change(20)
    signal.to_parquet("s3://quant-lake/signals/momentum_dagster.parquet")
    return signal
