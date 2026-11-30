"""cdp-base-connector-ozone-upload-test — CWO doc Ozone pattern.

Uploads a local file with ``LocalFilesystemToS3Operator`` through
``ozone_default`` and reads it back with ``S3Hook.read_key``. Same connection
and OBJECT_STORE bucket requirements as ``cdp-base-connector-ozone-s3-test``.

The local file is ``dags/spark/pi.py`` from the Git DAG bundle: with the
KubernetesExecutor every task runs in its own pod, so a file written to
``/tmp`` by an upstream task is not visible to the upload task.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.transfers.local_to_s3 import LocalFilesystemToS3Operator
from airflow.sdk import DAG, Param, task

CONN_ID = "ozone_default"
_BUNDLE_FILE = Path(__file__).resolve().parent / "spark" / "pi.py"
_DEST_KEY = "{{ params.key_prefix }}/{{ run_id }}/pi.py"

with DAG(
    dag_id="cdp-base-connector-ozone-upload-test",
    description="LocalFilesystemToS3Operator upload to Ozone + S3Hook read-back",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdp-base-connector", "ozone", "s3"],
    params={
        "bucket": Param("cwo-bcc-ozone-obs", type="string"),
        "key_prefix": Param("tmp/cwo-bcc-ozone-upload", type="string"),
    },
    default_args={"retries": 0},
) as dag:

    upload = LocalFilesystemToS3Operator(
        task_id="upload_to_ozone",
        filename=str(_BUNDLE_FILE),
        dest_key=_DEST_KEY,
        dest_bucket="{{ params.bucket }}",
        aws_conn_id=CONN_ID,
        replace=True,
    )

    @task
    def verify_and_cleanup(**context) -> None:
        bucket = context["params"]["bucket"]
        key = f"{context['params']['key_prefix']}/{context['run_id']}/pi.py"
        hook = S3Hook(aws_conn_id=CONN_ID)
        try:
            body = hook.read_key(key=key, bucket_name=bucket)
            print(f"s3://{bucket}/{key} -> {len(body)} bytes")
            assert body == _BUNDLE_FILE.read_text(encoding="utf-8")
        finally:
            try:
                hook.delete_objects(bucket, key)
            except Exception as exc:  # keep the original failure visible
                print(f"cleanup of s3://{bucket}/{key} failed: {exc}")

    upload >> verify_and_cleanup()
