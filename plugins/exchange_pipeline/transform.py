"""
Task — Transform raw API response into structured rows.
"""

from __future__ import annotations

import logging
from datetime import timedelta

from airflow.exceptions import AirflowException
from airflow.sdk.definitions.decorators import task

logger = logging.getLogger(__name__)


@task(
    retries=2,
    retry_delay=timedelta(minutes=1),
    execution_timeout=timedelta(seconds=15),
)
def transform_rates(raw_data: dict) -> list[dict]:
    """
    Nominal path: transforms the API response into individual rows.
    Failure path: if the format is invalid, raises an exception.
    """
    records = []
    base = raw_data["base_currency"]
    rates = raw_data.get("rates", {})
    api_date = raw_data.get("api_date", raw_data["execution_date"])
    execution_date = raw_data["execution_date"]

    # Structural check: rates must be a non-empty dict
    if not isinstance(rates, dict) or len(rates) == 0:
        raise AirflowException(
            f"Invalid rates format — type={type(rates)}, content={rates}"
        )

    for target_currency, rate_value in rates.items():
        records.append({
            "base_currency": base,
            "target_currency": target_currency.upper(),
            "rate": float(rate_value),
            "rate_date": api_date,
            "execution_date": execution_date,
        })

    logger.info(f"Transformation complete — {len(records)} rows produced")
    return records
