"""Daily end-of-day price ingestion."""

import os

import boto3
import pandas as pd
import requests
import yfinance as yf
from sqlalchemy import create_engine, text

DATA_DIR = os.getenv("DATA_DIR", "data")
VENDOR_API = "https://api.pricevendor.com/v2"
engine = create_engine("postgresql+psycopg2://quant:SuperSecret123@pg.research.internal:5432/research")


def load_vendor_prices(day: str) -> pd.DataFrame:
    response = requests.get(f"{VENDOR_API}/eod/{day}", timeout=30)
    return pd.DataFrame(response.json())


def load_reference() -> pd.DataFrame:
    return pd.read_sql("SELECT isin, ccy, sector FROM ref.instruments WHERE active = 1", engine)


def load_benchmarks() -> pd.DataFrame:
    return yf.download("SPY QQQ", start="2020-01-01")


def run(day: str) -> None:
    prices = load_vendor_prices(day)
    reference = load_reference()
    enriched = prices.merge(reference, on="isin")
    enriched.to_parquet(f"{DATA_DIR}/curated/prices/{day}.parquet")
    s3 = boto3.client("s3")
    s3.upload_file(f"{DATA_DIR}/curated/prices/{day}.parquet", "quant-lake", f"prices/{day}.parquet")
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO mart.daily_prices SELECT * FROM staging.prices WHERE trade_date = :d"))


if __name__ == "__main__":
    run("2024-01-02")
