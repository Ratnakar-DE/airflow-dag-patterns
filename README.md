# Airflow DAG Patterns

The DAG habits that keep a 60+ DAG estate boring in the best way: idempotent tasks, backfill-safe date handling, and alerts that fire before a stakeholder notices stale data.

> Portfolio examples: original code with sample tables, distilled from production Airflow/Cloud Composer work. No proprietary code or data.

## The patterns

### `dags/idempotent_etl_dag.py`
A daily ETL that can be re-run for any date, any number of times, and always lands the same result:

- **Partition-scoped writes.** Each run replaces exactly its own date partition (`WRITE_TRUNCATE` on a partition decorator), never appends blindly. Re-running Tuesday fixes Tuesday and touches nothing else.
- **Logical date, not wall clock.** All SQL is templated on `{{ ds }}`. A backfill for last March processes last March, even though it runs today.
- **`catchup=False` + explicit backfills.** The scheduler doesn't silently replay history after a deploy; backfills are deliberate, reviewed actions.

### `dags/sla_and_alerts_dag.py`
Freshness as a first-class check:

- **SLA on the load task** so a late run pages the owner, not the dashboard consumer.
- **A row-count sensor** that fails the DAG when the day's partition is empty — an empty load that "succeeds" is worse than a loud failure.
- **Failure callback** that posts a structured alert (DAG, task, logical date, log link) instead of a bare "task failed".

## Rules these examples follow

1. Tasks are idempotent or they don't ship.
2. No `datetime.now()` in task logic — the logical date is the only clock.
3. Retries with backoff for transient errors; no retries to paper over bad data.
4. Every DAG has an owner, tags, and a docstring saying what breaks downstream if it stops.

## Trying it

These target Apache Airflow 2.x (Cloud Composer compatible). The SQL is BigQuery-flavored; swap in your warehouse's partition syntax.

```bash
pip install "apache-airflow>=2.8,<3" apache-airflow-providers-google
airflow dags list-import-errors   # with dags/ on your DAGs folder path
```

## License

MIT
