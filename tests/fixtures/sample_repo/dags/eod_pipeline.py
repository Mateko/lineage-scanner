"""Nightly end-of-day pipeline: prices -> P&L -> report for the desks."""

from datetime import datetime

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import Asset

PNL_REPORT = Asset("s3://quant-lake/reports/daily_pnl/")


def _export_report():
    pnl = pd.read_sql("SELECT desk, pnl FROM mart.daily_pnl", "postgresql://warehouse.internal:5439/analytics")
    pnl.to_parquet("s3://quant-lake/reports/daily_pnl/latest.parquet")


with DAG("eod", start_date=datetime(2024, 1, 1), schedule="0 22 * * 1-5") as dag:
    stage = SQLExecuteQueryOperator(
        task_id="stage_fills",
        sql="INSERT INTO raw.fills SELECT * FROM oms.fills WHERE trade_date = '{{ ds }}'",
    )
    export = PythonOperator(task_id="export_report", python_callable=_export_report, outlets=[PNL_REPORT])
    stage >> export
