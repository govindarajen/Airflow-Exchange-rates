def import_sql_file(filepath: str) -> str:
    """
    Reads a SQL file and returns its content as a string.
    
    Args:
        filepath (str): The path to the SQL file.
    
    Returns:
        str: The content of the SQL file as a string.
    """
    with open(filepath, 'r', encoding='utf-8') as file:
        sql_content = file.read()
    return sql_content

from datetime import timedelta

from airflow.sdk.definitions.dag import DAG, dag
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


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
    dag_id="init_db",
    default_args=default_args,
    description="Multi-currency exchange rate monitoring pipeline",
    schedule=None,
    start_date=None,
    catchup=False,
    tags=["exchange-rates", "multi-currency", "ipssi"],
    max_active_runs=1,
)
def exchange_rate_pipeline() -> None:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    init_db = SQLExecuteQueryOperator(
        task_id="init_db",
        conn_id="postgres_default",
        sql=import_sql_file("sql/init_db.sql"),
    )

    # ───────────────────────────────────────
    start >> init_db >> end


dag_instance = exchange_rate_pipeline()