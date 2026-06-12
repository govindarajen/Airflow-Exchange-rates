"""
Task — Extract exchange rates from Frankfurter API.
"""

from __future__ import annotations

import logging
from datetime import timedelta

import requests
from airflow.exceptions import AirflowException
from airflow.sdk.definitions.decorators import task

from exchange_pipeline.utils import (
    FRANKFURTER_API_URL,
    VAR_BASE_CURRENCY,
    VAR_TARGET_CURRENCIES,
    get_variable,
)

logger = logging.getLogger(__name__)


@task(
    retries=3,
    retry_delay=timedelta(minutes=2),
    execution_timeout=timedelta(seconds=30),
    retry_exponential_backoff=True,
)
def extract_exchange_rates(**context) -> dict:
    """
    Nominal path: queries the Frankfurter API and returns raw rates.
    Failure path: on HTTP error or timeout, raises an exception
                  (automatic retry with exponential backoff).
    """
    base = get_variable(VAR_BASE_CURRENCY, "EUR")
    targets = get_variable(VAR_TARGET_CURRENCIES, "USD,GBP,JPY,CHF,CAD")
    execution_date = context["logical_date"].strftime("%Y-%m-%d")

    logger.info(f"Fetching rates — base={base}, targets={targets}")

    try:
        response = requests.get(
            f"{FRANKFURTER_API_URL}/latest",
            params={"from": base, "to": targets},
            timeout=20,
        )
        response.raise_for_status()
        data = response.json()
    except requests.exceptions.Timeout:
        raise AirflowException(
            "Timeout while calling Frankfurter API"
        )
    except requests.exceptions.HTTPError as e:
        raise AirflowException(
            f"HTTP error {e.response.status_code} from Frankfurter API"
        )
    except requests.exceptions.RequestException as e:
        raise AirflowException(
            f"Connection error to Frankfurter API: {e}"
        )

    logger.info(
        f"Response received — base={data.get('base')}, "
        f"date={data.get('date')}, {len(data.get('rates', {}))} rates"
    )

    return {
        "base_currency": data.get("base", base),
        "target_currencies": targets,
        "rates": data.get("rates", {}),
        "api_date": data.get("date", execution_date),
        "execution_date": execution_date,
    }
