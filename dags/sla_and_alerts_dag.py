"""Freshness checks, SLAs, and alerts that say something useful.

Portfolio example. An empty load that "succeeds" is worse than a loud
failure: dashboards keep rendering, numbers quietly go stale, and the
first alert is a stakeholder asking why. This DAG fails on purpose
when the day's data is missing, and its alert carries enough context
to start debugging from the notification itself.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)


def alert_on_failure(context) -> None:
    """Structured failure alert. Swap the log line for Slack/PagerDuty."""
    ti = context["task_instance"]
    message = {
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "logical_date": str(context["logical_date"]),
        "try_number": ti.try_number,
        "log_url": ti.log_url,
    }
    log.error("DAG failure alert: %s", message)


def check_partition_not_empty(ds: str, row_count: int) -> None:
    """Fail loudly when a day's partition landed empty.

    In production ``row_count`` comes from a BigQuery query against the
    partition; it is a parameter here so the logic is unit-testable
    without a warehouse.
    """
    if row_count == 0:
        raise AirflowFailException(
            f"Partition {ds} is empty. Failing the DAG so downstream "
            "consumers see a clear signal instead of stale data."
        )
    log.info("Partition %s OK: %s rows", ds, row_count)


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": alert_on_failure,
    # Page the owner if the load is not done 2 hours after schedule,
    # before the morning dashboards are read.
    "sla": timedelta(hours=2),
}

with DAG(
    dag_id="orders_freshness_check",
    description="Fail loudly when the daily orders partition is empty.",
    schedule="30 6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["data-quality", "alerts", "portfolio-example"],
) as dag:
    dag.doc_md = __doc__

    PythonOperator(
        task_id="check_orders_partition",
        python_callable=check_partition_not_empty,
        # Replace 0 with a BigQuery count query in a real deployment;
        # templated ds keeps backfills honest.
        op_kwargs={"ds": "{{ ds }}", "row_count": 0},
    )
