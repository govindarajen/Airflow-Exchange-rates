"""
Shared utilities for the exchange rate pipeline.
"""

from __future__ import annotations

import logging
from typing import Any

from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
DAG_ID = "exchange_rate_pipeline"
SCHEDULE = "0 */6 * * *"

# Airflow Variable names
VAR_BASE_CURRENCY = "exchange_base_currency"
VAR_TARGET_CURRENCIES = "exchange_target_currencies"
VAR_ALERT_THRESHOLD = "alert_threshold_pct"
VAR_FRESHNESS_THRESHOLD = "freshness_threshold_hours"

# PostgreSQL connection
POSTGRES_CONN_ID = "postgres_default"

# Frankfurter API
FRANKFURTER_API_URL = "https://api.frankfurter.app"


def get_variable(key: str, default: Any) -> Any:
    """Fetch an Airflow Variable with a fallback default."""
    try:
        return Variable.get(key, default_var=default)
    except Exception:
        return default


def get_db_hook() -> PostgresHook:
    """Return a configured PostgresHook."""
    return PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
