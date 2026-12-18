"""DAG factory: one ingestion DAG per feed in config/feeds.yaml.

    wait_for_file  ->  validate_file  ->  load_to_bigquery  ->  audit_row_count
       (late-feed alert)   (drift/type/null      (idempotent           (warehouse count
                            checks, alert)        partition load)        == file count)

Adding a feed = adding one YAML entry. No DAG code changes.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.sensors.gcs import GCSObjectsWithPrefixExistenceSensor
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator

try:  # Airflow 3
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.sdk.exceptions import AirflowFailException
except ImportError:  # Airflow 2.x
    from airflow.exceptions import AirflowFailException
    from airflow.operators.python import PythonOperator

from feedpipe.alerts import LATE_FEED, ROW_COUNT_MISMATCH, VALIDATION_FAILED, build_alert, send_alert
from feedpipe.config import FeedConfig, load_feeds
from feedpipe.scheduling import partition_decorator, sensor_timeout_seconds
from feedpipe.validation import load_schema, validate_csv_text

PROJECT_ROOT = Path(os.environ.get("FEEDPIPE_HOME", Path(__file__).resolve().parents[1]))
FEEDS_FILE = PROJECT_ROOT / "config" / "feeds.yaml"
GCP_CONN_ID = os.environ.get("FEEDPIPE_GCP_CONN_ID", "google_cloud_default")


def _late_feed_callback(feed: FeedConfig):
    def callback(context):
        send_alert(
            build_alert(
                feed.name,
                LATE_FEED,
                context["ds"],
                f"no file under gs://{feed.gcs_bucket}/{feed.prefix_for(context['ds'])} "
                f"by {feed.expected_by_utc} UTC",
                feed.owner,
            )
        )

    return callback


def _validate_file(feed: FeedConfig, ds: str, **_) -> dict:
    gcs = GCSHook(gcp_conn_id=GCP_CONN_ID)
    prefix = feed.prefix_for(ds)
    objects = sorted(o for o in gcs.list(feed.gcs_bucket, prefix=prefix) if o.endswith(".csv"))
    if not objects:
        raise AirflowFailException(f"sensor passed but no .csv objects under {prefix}")

    schema = load_schema(PROJECT_ROOT / feed.schema_file)
    total_rows, failures = 0, []
    for obj in objects:
        text = gcs.download(feed.gcs_bucket, obj).decode("utf-8-sig")
        report = validate_csv_text(feed.name, text, schema, min_rows=0, max_null_ratio=feed.max_null_ratio)
        total_rows += report.row_count
        if not report.ok:
            failures.append(f"{obj}\n{report.summary()}")

    if total_rows < feed.min_rows:
        failures.append(f"total rows {total_rows} below minimum {feed.min_rows}")

    if failures:
        details = "\n\n".join(failures)
        send_alert(build_alert(feed.name, VALIDATION_FAILED, ds, details, feed.owner))
        raise AirflowFailException(details)  # no retries: the file itself is bad

    return {"objects": objects, "row_count": total_rows}


def _audit_row_count(feed: FeedConfig, ds: str, ti, **_) -> int:
    expected = ti.xcom_pull(task_ids="validate_file")["row_count"]
    client = BigQueryHook(gcp_conn_id=GCP_CONN_ID, use_legacy_sql=False).get_client(
        project_id=feed.bq_project
    )
    from google.cloud import bigquery  # imported lazily: only needed at run time

    job = client.query(
        f"SELECT COUNT(*) AS n FROM `{feed.table_id}` WHERE DATE(`{feed.partition_field}`) = @ds",
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("ds", "DATE", ds)]
        ),
    )
    loaded = next(iter(job.result())).n
    if loaded != expected:
        details = f"file had {expected} rows, BigQuery partition {ds} has {loaded}"
        send_alert(build_alert(feed.name, ROW_COUNT_MISMATCH, ds, details, feed.owner))
        raise AirflowFailException(details)
    return loaded


def build_dag(feed: FeedConfig) -> DAG:
    schema_fields = [
        {"name": c.name, "type": c.type, "mode": c.mode} for c in load_schema(PROJECT_ROOT / feed.schema_file)
    ]

    with DAG(
        dag_id=f"ingest_{feed.name}",
        description=f"GCS -> BigQuery ingestion for {feed.name}",
        schedule=feed.schedule,
        start_date=datetime(2026, 1, 1),
        catchup=False,  # backfills are run explicitly: `airflow dags backfill`
        max_active_runs=1,
        render_template_as_native_obj=True,
        default_args={
            "owner": feed.owner,
            "retries": 2,
            "retry_delay": timedelta(minutes=5),
        },
        tags=["feedpipe", *feed.tags],
    ) as dag:
        wait_for_file = GCSObjectsWithPrefixExistenceSensor(
            task_id="wait_for_file",
            bucket=feed.gcs_bucket,
            prefix=feed.prefix_for("{{ ds }}"),
            google_cloud_conn_id=GCP_CONN_ID,
            mode="reschedule",  # frees the worker slot between pokes
            poke_interval=10 * 60,
            timeout=sensor_timeout_seconds(feed.expected_by_utc),
            retries=0,
            on_failure_callback=_late_feed_callback(feed),
        )

        validate_file = PythonOperator(
            task_id="validate_file",
            python_callable=_validate_file,
            op_kwargs={"feed": feed},
        )

        load_to_bigquery = GCSToBigQueryOperator(
            task_id="load_to_bigquery",
            bucket=feed.gcs_bucket,
            source_objects="{{ ti.xcom_pull(task_ids='validate_file')['objects'] }}",
            destination_project_dataset_table=partition_decorator(feed.table_id, "{{ ds_nodash }}"),
            schema_fields=schema_fields,
            source_format="CSV",
            skip_leading_rows=1,
            write_disposition="WRITE_TRUNCATE",  # replaces only this day's partition
            create_disposition="CREATE_IF_NEEDED",
            time_partitioning={"type": "DAY", "field": feed.partition_field},
            gcp_conn_id=GCP_CONN_ID,
        )

        audit_row_count = PythonOperator(
            task_id="audit_row_count",
            python_callable=_audit_row_count,
            op_kwargs={"feed": feed},
        )

        wait_for_file >> validate_file >> load_to_bigquery >> audit_row_count

    return dag


for _feed in load_feeds(FEEDS_FILE):
    globals()[f"ingest_{_feed.name}"] = build_dag(_feed)
