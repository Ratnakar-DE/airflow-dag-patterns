"""Idempotent daily ETL: safe to re-run, safe to backfill.

Portfolio example. The two decisions that do the work:

1. Every write is scoped to the run's logical-date partition and
   replaces it wholesale, so re-running a date repairs that date
   instead of duplicating it.
2. All SQL is templated on ``{{ ds }}`` (the logical date), never on
   the wall clock, so a backfill processes the date it claims to.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)

PROJECT = "my-project"
DATASET = "warehouse"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="idempotent_daily_orders_etl",
    description="Daily orders load; partition-replace, backfill-safe.",
    schedule="0 6 * * *",  # 06:00 UTC daily
    start_date=datetime(2026, 1, 1),
    catchup=False,  # backfills are deliberate, not a deploy side-effect
    max_active_runs=1,
    default_args=default_args,
    tags=["etl", "bigquery", "portfolio-example"],
) as dag:
    dag.doc_md = __doc__

    # Stage the day's source rows. Templated on ds so backfills read
    # the right slice of the source, not "today".
    stage = BigQueryInsertJobOperator(
        task_id="stage_orders",
        configuration={
            "query": {
                "query": f"""
                    SELECT *
                    FROM `{PROJECT}.raw.orders`
                    WHERE DATE(ordered_at) = DATE('{{{{ ds }}}}')
                """,
                "useLegacySql": False,
                "destinationTable": {
                    "projectId": PROJECT,
                    "datasetId": "staging",
                    "tableId": "orders_{{ ds_nodash }}",
                },
                "writeDisposition": "WRITE_TRUNCATE",
            }
        },
    )

    # Replace exactly one partition of the target. The $YYYYMMDD
    # partition decorator + WRITE_TRUNCATE is what makes re-runs safe:
    # run it once or ten times, the partition holds one copy of the day.
    load = BigQueryInsertJobOperator(
        task_id="load_orders_partition",
        configuration={
            "query": {
                "query": """
                    SELECT
                        order_id,
                        customer_id,
                        order_total,
                        status,
                        ordered_at
                    FROM `{{ params.project }}.staging.orders_{{ ds_nodash }}`
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY order_id ORDER BY ordered_at DESC
                    ) = 1
                """,
                "useLegacySql": False,
                "destinationTable": {
                    "projectId": PROJECT,
                    "datasetId": DATASET,
                    "tableId": "orders${{ ds_nodash }}",
                },
                "writeDisposition": "WRITE_TRUNCATE",
            }
        },
        params={"project": PROJECT},
    )

    stage >> load
