"""
DAG — Multi-currency exchange rate monitoring pipeline
=======================================================
Extraction from Frankfurter API, raw storage, transformation,
quality checks, alert detection, and logging.

Uses TaskFlow API (@dag, @task) with tasks modularised
in the exchange_pipeline plugin package.

Expected Airflow Variables:
  - exchange_base_currency       (str, default: EUR)
  - exchange_target_currencies   (str, default: USD,GBP,JPY,CHF,CAD)
  - alert_threshold_pct          (float, default: 2.0)
  - freshness_threshold_hours    (int, default: 72)

Expected Airflow Connection:
  - postgres_default (PostgreSQL)
"""

from __future__ import annotations

from datetime import timedelta

import pendulum

from airflow.sdk.definitions.dag import DAG, dag
from airflow.providers.standard.operators.empty import EmptyOperator

from exchange_pipeline.detect import detect_variations
from exchange_pipeline.extract import extract_exchange_rates
from exchange_pipeline.load_rejected import load_rejected
from exchange_pipeline.load_valid import load_valid
from exchange_pipeline.log import update_execution_log
from exchange_pipeline.quality import quality_checks
from exchange_pipeline.store_raw import store_raw
from exchange_pipeline.transform import transform_rates
from exchange_pipeline.utils import DAG_ID, SCHEDULE

default_args = {
    "owner": "tp_groupe_coodien_aittayeb_dzir_lekouara_hamma",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

@dag(
    dag_id=DAG_ID,
    default_args=default_args,
    description="Multi-currency exchange rate monitoring pipeline",
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2026, 6, 10, tz="UTC"),
    catchup=False,
    tags=["exchange-rates", "multi-currency", "ipssi"],
    max_active_runs=1,
)
def exchange_rate_pipeline() -> None:
    # Start / End markers
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # Pipeline tasks
    raw_data = extract_exchange_rates()
    saved = store_raw(raw_data)
    records = transform_rates(raw_data)
    quality = quality_checks(records)

    valid = quality["valid"]
    rejected = quality["rejected"]
    stats = quality["stats"]

    loaded = load_valid(valid)
    rejected_loaded = load_rejected(rejected)
    alerts = detect_variations(valid)
    log_entry = update_execution_log(stats, loaded)

    # ───────────────────────────────────────
    start >> raw_data >> saved >> records >> quality

    valid >> loaded >> log_entry >> end
    valid >> alerts >> end
    rejected >> rejected_loaded >> end


# Instantiate the DAG
dag_instance = exchange_rate_pipeline()
