"""
Task — Store raw API response into raw_exchange_rates table.
"""

from __future__ import annotations

import json
import logging
from datetime import timedelta

from airflow.sdk.definitions.decorators import task

from exchange_pipeline.utils import get_db_hook

logger = logging.getLogger(__name__)


@task(
    retries=2,
    retry_delay=timedelta(minutes=1),
    execution_timeout=timedelta(seconds=10),
)
def store_raw(raw_data: dict) -> int:
    """
    Nominal path: inserts the raw response into raw_exchange_rates.
    Failure path: raises an exception if the insert fails.
    """
    hook = get_db_hook()
    execution_date = raw_data["execution_date"]

    sql = """
        INSERT INTO raw_exchange_rates
            (base_currency, target_currencies, raw_response, api_date, execution_date)
        VALUES (%s, %s, %s::jsonb, %s, %s)
        RETURNING id
    """
    result = hook.get_first(
        sql,
        parameters=(
            raw_data["base_currency"],
            raw_data["target_currencies"],
            json.dumps(raw_data["rates"]),
            raw_data["api_date"],
            execution_date,
        ),
    )
    raw_id = result[0] if result else 0
    logger.info(f"Raw data stored — id={raw_id}")
    return raw_id
