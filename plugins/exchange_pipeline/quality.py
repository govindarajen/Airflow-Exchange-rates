"""
Task — Data quality checks (5 dimensions).
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta

import pendulum
from airflow.sdk.definitions.decorators import task

from exchange_pipeline.utils import (
    VAR_FRESHNESS_THRESHOLD,
    get_db_hook,
    get_variable,
)

logger = logging.getLogger(__name__)


@task(
    retries=1,
    retry_delay=timedelta(minutes=1),
    execution_timeout=timedelta(seconds=30),
    multiple_outputs=True,
)
def quality_checks(records: list[dict], **context) -> dict:
    """
    Quality checks across 5 dimensions:
      1. Completeness  — all required fields are present
      2. Consistency   — base != target, rate strictly positive
      3. Freshness     — rate date is not too old
      4. Uniqueness    — no duplicate on (base, target, rate_date)
      5. Structure     — all expected fields are present

    Nominal path: returns {valid, rejected, stats}.
    Failure path: does not raise (graceful degradation),
                  invalid rows go to the cemetery.
    """
    freshness_hours = int(
        get_variable(VAR_FRESHNESS_THRESHOLD, 72)
    )
    execution_date = context["logical_date"].strftime("%Y-%m-%d")
    expected_fields = {
        "base_currency", "target_currency", "rate",
        "rate_date", "execution_date",
    }

    # Fetch existing pairs (for uniqueness check)
    hook = get_db_hook()
    existing_pairs: set[tuple] = set()
    try:
        rows = hook.get_records(
            "SELECT base_currency, target_currency, rate_date FROM exchange_rates"
        )
        existing_pairs = {(r[0], r[1], str(r[2])) for r in rows}
    except Exception:
        logger.warning(
            "Could not fetch existing records for uniqueness check"
        )

    valid_records: list[dict] = []
    rejected_records: list[dict] = []
    fresh_date = pendulum.today(tz="UTC").subtract(hours=freshness_hours)

    for rec in records:
        rejection_reasons: list[str] = []

        # -- 1. Completeness --
        missing = [
            f
            for f in ["base_currency", "target_currency", "rate", "rate_date"]
            if rec.get(f) is None
            or (isinstance(rec.get(f), str) and rec.get(f) == "")
        ]
        if missing:
            rejection_reasons.append(
                f"Completeness: missing fields {missing}"
            )

        # -- 2. Consistency --
        if rec.get("base_currency") == rec.get("target_currency"):
            rejection_reasons.append(
                "Consistency: base_currency == target_currency"
            )
        try:
            rate_val = float(rec.get("rate", -1))
            if rate_val <= 0:
                rejection_reasons.append(
                    f"Consistency: invalid rate ({rate_val})"
                )
        except (TypeError, ValueError):
            rejection_reasons.append(
                f"Consistency: non-numeric rate ({rec.get('rate')})"
            )

        # -- 3. Freshness --
        try:
            rate_dt = pendulum.parse(rec.get("rate_date", ""))
            if rate_dt < fresh_date:
                rejection_reasons.append(
                    f"Freshness: date too old ({rec.get('rate_date')})"
                )
        except Exception:
            rejection_reasons.append(
                f"Freshness: invalid date ({rec.get('rate_date')})"
            )

        # -- 4. Uniqueness --
        pair_key = (
            rec.get("base_currency"),
            rec.get("target_currency"),
            str(rec.get("rate_date", "")),
        )
        if pair_key in existing_pairs:
            rejection_reasons.append(
                f"Uniqueness: existing duplicate ({pair_key})"
            )

        # -- 5. Structure --
        rec_fields = set(rec.keys())
        missing_struct = expected_fields - rec_fields
        extra_fields = rec_fields - expected_fields
        issues: list[str] = []
        if missing_struct:
            issues.append(f"missing {missing_struct}")
        if extra_fields:
            issues.append(f"unexpected {extra_fields}")
        if issues:
            rejection_reasons.append(f"Structure: {'; '.join(issues)}")

        if rejection_reasons:
            rejected_records.append({
                "base_currency": rec.get("base_currency"),
                "target_currency": rec.get("target_currency"),
                "raw_data": json.dumps(rec, default=str),
                "rejection_reason": " | ".join(rejection_reasons),
                "execution_date": execution_date,
            })
        else:
            valid_records.append(rec)
            existing_pairs.add(pair_key)

    logger.info(
        f"Quality: {len(records)} received, "
        f"{len(valid_records)} valid, {len(rejected_records)} rejected"
    )

    # Log each quality dimension
    dq_logs: list[dict] = []
    dimensions_map = {
        "Completeness": "completeness",
        "Consistency": "consistency",
        "Freshness": "freshness",
        "Uniqueness": "uniqueness",
        "Structure": "structure",
    }
    all_rejections = [r["rejection_reason"] for r in rejected_records]

    for dim_name, dim_key in dimensions_map.items():
        dim_rejections = [r for r in all_rejections if dim_name in r]
        status = "FAIL" if dim_rejections else "PASS"
        details = (
            f"{len(dim_rejections)} rejection(s): "
            + "; ".join(dim_rejections[:5])
            if dim_rejections
            else "No rejection"
        )
        dq_logs.append({
            "execution_date": execution_date,
            "check_name": f"dq_{dim_key}",
            "dimension": dim_key,
            "status": status,
            "details": details,
        })

    # Insert quality logs
    try:
        for log_entry in dq_logs:
            hook.run(
                """
                INSERT INTO data_quality_log
                    (execution_date, check_name, dimension, status, details)
                VALUES (%s, %s, %s, %s, %s)
                """,
                parameters=(
                    log_entry["execution_date"],
                    log_entry["check_name"],
                    log_entry["dimension"],
                    log_entry["status"],
                    log_entry["details"],
                ),
            )
    except Exception as e:
        logger.error(f"Error inserting quality logs: {e}")

    return {
        "valid": valid_records,
        "rejected": rejected_records,
        "stats": {
            "received": len(records),
            "valid": len(valid_records),
            "rejected": len(rejected_records),
        },
    }
