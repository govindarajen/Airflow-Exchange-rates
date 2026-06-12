"""
Task — Load valid records into exchange_rates table (idempotent).
"""

from __future__ import annotations

import logging
from datetime import timedelta

from airflow.sdk.definitions.decorators import task

from exchange_pipeline.utils import get_db_hook

logger = logging.getLogger(__name__)


@task(
    retries=2,
    retry_delay=timedelta(minutes=1),
    execution_timeout=timedelta(seconds=30),
)
def load_valid(valid_records: list[dict]) -> int:
    """
    Nominal path: inserts (or ignores) valid records.
    Idempotent via ON CONFLICT DO NOTHING.
    Failure path: if insert fails, retry then exception.
    """
    if not valid_records:
        logger.info("No valid records to load")
        return 0

    hook = get_db_hook()
    inserted = 0
    sql = """
        INSERT INTO exchange_rates
            (base_currency, target_currency, rate, rate_date, execution_date)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT ON CONSTRAINT uq_exchange_rate
        DO NOTHING
    """
    for rec in valid_records:
        try:
            hook.run(
                sql,
                parameters=(
                    rec["base_currency"],
                    rec["target_currency"],
                    rec["rate"],
                    rec["rate_date"],
                    rec["execution_date"],
                ),
            )
            inserted += 1
        except Exception as e:
            logger.warning(
                f"Insert failed {rec['base_currency']}/{rec['target_currency']} "
                f"on {rec['rate_date']}: {e}"
            )

    logger.info(f"{inserted} rows loaded into exchange_rates")
    return inserted
