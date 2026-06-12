"""
Task — Load rejected records into the cemetery table.
"""

from __future__ import annotations

import logging
from datetime import timedelta

from airflow.sdk.definitions.decorators import task

from exchange_pipeline.utils import get_db_hook

logger = logging.getLogger(__name__)


@task(
    retries=1,
    retry_delay=timedelta(minutes=1),
    execution_timeout=timedelta(seconds=15),
)
def load_rejected(rejected_records: list[dict]) -> int:
    """
    Nominal path: inserts rejections into rejected_records.
    Failure path: logs a warning but does not block the pipeline.
    """
    if not rejected_records:
        logger.info("No rejected records")
        return 0

    hook = get_db_hook()
    loaded = 0
    sql = """
        INSERT INTO rejected_records
            (execution_date, base_currency, target_currency,
             raw_data, rejection_reason)
        VALUES (%s, %s, %s, %s, %s)
    """
    for rec in rejected_records:
        try:
            hook.run(
                sql,
                parameters=(
                    rec["execution_date"],
                    rec.get("base_currency"),
                    rec.get("target_currency"),
                    rec["raw_data"],
                    rec["rejection_reason"][:500],
                ),
            )
            loaded += 1
        except Exception as e:
            logger.error(f"Error loading rejected record: {e}")

    logger.info(f"{loaded} rows loaded into rejected_records")
    return loaded
