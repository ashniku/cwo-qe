"""cdp-base-connector-hdfs-upload-test — upload bundle file to HDFS (product doc pattern).

Uploads ``dags/spark/pi.py`` from the Git DAG bundle to HDFS via ``WebHDFSHook``
and ``webhdfs_default``, then verifies with a list/read/delete.

Connection: same as ``cdp-base-connector-hdfs-test`` (``webhdfs_default``).
"""

from __future__ import annotations

import uuid
from pathlib import Path

from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook
from datetime import datetime

from airflow.sdk import DAG, Param, task

from helpers.cdp_base_connector import bcc_truststore_env

CONN_ID = "webhdfs_default"
_BUNDLE_PI = Path(__file__).resolve().parent / "spark" / "pi.py"


with DAG(
    dag_id="cdp-base-connector-hdfs-upload-test",
    description="WebHDFS upload of bundle spark/pi.py on CDP Base (BCC)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdp-base-connector", "hdfs", "webhdfs", "kerberos"],
    params={
        "hdfs_base_dir": Param("/tmp/cwo-bcc-hdfs-upload", type="string"),
    },
    default_args={"retries": 0},
) as dag:

    @task
    @bcc_truststore_env()
    def upload_and_verify(**context) -> dict:
        if not _BUNDLE_PI.is_file():
            raise FileNotFoundError(f"bundle file missing: {_BUNDLE_PI}")
        suffix = uuid.uuid4().hex[:8]
        base = context["params"]["hdfs_base_dir"].rstrip("/")
        run_dir = f"{base}/{suffix}"
        hdfs_path = f"{run_dir}/pi.py"
        client = WebHDFSHook(webhdfs_conn_id=CONN_ID).get_conn()
        try:
            client.makedirs(run_dir)
            with open(_BUNDLE_PI, encoding="utf-8") as local_fp:
                payload = local_fp.read()
            client.write(
                hdfs_path,
                data=payload,
                encoding="utf-8",
                overwrite=True,
            )
            listing = client.list(run_dir)
            assert "pi.py" in listing
            with client.read(hdfs_path, encoding="utf-8") as reader:
                read_back = reader.read()
            assert "SparkSession" in read_back
            print(f"Uploaded {_BUNDLE_PI} -> {hdfs_path}")
        finally:
            client.delete(run_dir, recursive=True)
        return {"hdfs_path": hdfs_path, "bytes": len(payload)}

    upload_and_verify()
