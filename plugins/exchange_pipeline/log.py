"""
Task — Update the execution log table.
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
    execution_timeout=timedelta(seconds=15),
)
def update_execution_log(
    stats: dict,
    inserted: int,
    **context,
) -> None:
    """
    Nominal path: inserts or updates a row in execution_log.
    Failure path: logs an error (non-blocking).
    """
    hook = get_db_hook()
    execution_date = context["logical_date"].strftime("%Y-%m-%d")
    dag_run_id = (
        context["dag_run"].run_id
        if context.get("dag_run")
        else "manual"
    )
    start_date = (
        context["dag_run"].start_date
        if context.get("dag_run")
        else None
    )

    try:
        hook.run(
            """
            INSERT INTO execution_log
                (execution_date, dag_run_id, status,
                 lines_received, lines_valid, lines_rejected,
                 lines_inserted, started_at, finished_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT ON CONSTRAINT uq_execution_log
            DO UPDATE SET
                status = EXCLUDED.status,
                lines_received = EXCLUDED.lines_received,
                lines_valid = EXCLUDED.lines_valid,
                lines_rejected = EXCLUDED.lines_rejected,
                lines_inserted = EXCLUDED.lines_inserted,
                finished_at = NOW()
            """,
            parameters=(
                execution_date,
                dag_run_id,
                "success",
                stats.get("received", 0),
                stats.get("valid", 0),
                stats.get("rejected", 0),
                inserted,
                start_date,
            ),
        )
        logger.info("Execution log updated")
    except Exception as e:
        logger.error(f"Error updating execution_log: {e}")
