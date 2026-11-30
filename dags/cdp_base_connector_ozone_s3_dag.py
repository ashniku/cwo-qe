"""cdp-base-connector-ozone-s3-test — S3 API roundtrip against Ozone S3 gateway.

Matches the CWO doc Ozone pattern (``S3Hook`` + ``ozone_default`` AWS connection).
Requires a reachable Ozone **S3 Gateway** endpoint and access keys — not the same
as WebHDFS on HDFS NameNode.

Airflow connection ``ozone_default``:

* Connection Type: Amazon Web Services
* AWS Access Key ID / Secret Access Key: from Ozone S3 credentials
* Extra: ``{"endpoint_url": "https://<s3-gateway-host>:<port>", "verify": "...",
  "config_kwargs": {"request_checksum_calculation": "when_required",
  "response_checksum_validation": "when_required"}}`` — the S3 gateway cannot
  decode botocore's default checksum trailer.

The bucket must use the ``OBJECT_STORE`` (or ``LEGACY``) layout:
``ozone sh bucket create --layout OBJECT_STORE /s3v/cwo-bcc-ozone-obs``.
"""

from __future__ import annotations

import uuid

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime

from airflow.sdk import DAG, Param, task

CONN_ID = "ozone_default"


with DAG(
    dag_id="cdp-base-connector-ozone-s3-test",
    description="Put/get/delete object via Ozone S3 gateway from a CWO task pod",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdp-base-connector", "ozone", "s3"],
    params={
        "bucket": Param("cwo-bcc-ozone-obs", type="string"),
        "key_prefix": Param("tmp/cwo-bcc-ozone", type="string"),
    },
    default_args={"retries": 0},
) as dag:

    @task
    def ozone_s3_roundtrip(**context) -> dict:
        suffix = uuid.uuid4().hex[:8]
        bucket = context["params"]["bucket"]
        key = f"{context['params']['key_prefix'].strip('/')}/{suffix}/hello.txt"
        body = f"cwo-bcc-ozone test {suffix}\n"
        hook = S3Hook(aws_conn_id=CONN_ID)
        try:
            hook.load_string(body, key=key, bucket_name=bucket, replace=True)
            read_back = hook.read_key(key=key, bucket_name=bucket)
            print(f"s3://{bucket}/{key} -> {read_back!r}")
            assert read_back == body
        finally:
            try:
                hook.delete_objects(bucket, key)
            except Exception as exc:  # keep the original failure visible
                print(f"cleanup of s3://{bucket}/{key} failed: {exc}")
        return {"bucket": bucket, "key": key}

    ozone_s3_roundtrip()
