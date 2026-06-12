"""
Task — Detect exchange rate variations exceeding the configured threshold.
"""

from __future__ import annotations

import logging
from datetime import timedelta

from airflow.sdk.definitions.decorators import task

from exchange_pipeline.utils import (
    VAR_ALERT_THRESHOLD,
    get_db_hook,
    get_variable,
)

logger = logging.getLogger(__name__)


@task(
    retries=2,
    retry_delay=timedelta(minutes=1),
    execution_timeout=timedelta(seconds=30),
)
def detect_variations(valid_records: list[dict], **context) -> int:
    """
    Compares current rates with the latest known value.
    If the deviation exceeds the configurable threshold, writes to alert_variations.

    Default threshold: 2.0% (Airflow variable 'alert_threshold_pct').
    Justification: a 2% threshold captures significant forex movements
    without generating false positives on daily noise (~0.3-0.8% for major pairs).
    """
    threshold = float(get_variable(VAR_ALERT_THRESHOLD, 2.0))
    execution_date = context["logical_date"].strftime("%Y-%m-%d")

    if not valid_records:
        logger.info("No valid records for alert detection")
        return 0

    hook = get_db_hook()

    # Retrieve previous rates per pair
    previous_rates: dict[tuple, float] = {}
    for rec in valid_records:
        pair = (rec["base_currency"], rec["target_currency"])
        try:
            result = hook.get_first(
                """
                SELECT rate FROM exchange_rates
                WHERE base_currency = %s
                  AND target_currency = %s
                  AND rate_date < %s
                ORDER BY rate_date DESC
                LIMIT 1
                """,
                parameters=(
                    rec["base_currency"],
                    rec["target_currency"],
                    rec["rate_date"],
                ),
            )
            if result:
                previous_rates[pair] = float(result[0])
        except Exception:
            continue

    alerts_written = 0
    for rec in valid_records:
        pair = (rec["base_currency"], rec["target_currency"])
        current = rec["rate"]

        if pair not in previous_rates:
            continue

        previous = previous_rates[pair]

        if previous == 0:
            continue

        variation = abs((current - previous) / previous) * 100

        if variation > threshold:
            try:
                hook.run(
                    """
                    INSERT INTO alert_variations
                        (base_currency, target_currency,
                         previous_rate, current_rate,
                         variation_pct, alert_threshold, execution_date)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    parameters=(
                        rec["base_currency"],
                        rec["target_currency"],
                        previous,
                        current,
                        round(variation, 4),
                        threshold,
                        execution_date,
                    ),
                )
                alerts_written += 1
                logger.warning(
                    f"ALERT — {rec['base_currency']}/{rec['target_currency']}: "
                    f"{previous} -> {current} ({variation:.2f}%)"
                )
            except Exception as e:
                logger.error(f"Error writing alert for {pair}: {e}")

    logger.info(
        f"Detection complete — {alerts_written} alert(s) written "
        f"(threshold={threshold}%)"
    )
    return alerts_written
