"""cdp-base-connector-hdfs-test — WebHDFS roundtrip on a CDP Base cluster via BCC.

Matches the product doc pattern (``WebHDFSHook`` + ``webhdfs_default`` connection) while
using the Kerberos ticket and TLS truststore that CWO/BCC inject into task pods
(``[core] security = kerberos`` in ``airflow.cfg``).

Prerequisites
-------------
Airflow connection ``webhdfs_default`` (Admin → Connections):

* Connection Type: Apache WebHDFS
* Host: comma-separated NameNode hosts (``hdfs-site.xml`` →
  ``dfs.namenode.https-address.*``)
* Port: ``20102`` when ``dfs.http.policy=HTTPS_ONLY``
* Login / Password: leave blank (Kerberos)
* Extra::

    {"use_ssl": true, "verify": "/etc/cdp-base-connector/tls-pem/truststore.pem"}

Each run creates ``/tmp/cwo-bcc-hdfs-<suffix>/hello.txt``, reads it back,
then deletes the directory.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook
from airflow.sdk import DAG, Param, task
from helpers.cdp_base_connector import bcc_truststore_env

CONN_ID = "webhdfs_default"


with DAG(
    dag_id="cdp-base-connector-hdfs-test",
    description=(
        "WebHDFS mkdir/write/read/list/delete on CDP Base via Base Connector"
    ),
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdp-base-connector", "hdfs", "webhdfs", "kerberos"],
    params={
        "hdfs_base_dir": Param("/tmp/cwo-bcc-hdfs", type="string"),
    },
) as dag:

    @task
    @bcc_truststore_env()
    def hdfs_roundtrip(**context) -> dict:
        client = WebHDFSHook(webhdfs_conn_id=CONN_ID).get_conn()
        suffix = uuid.uuid4().hex[:8]
        base = context["params"]["hdfs_base_dir"].rstrip("/")
        run_dir = f"{base}/{suffix}"
        file_path = f"{run_dir}/hello.txt"
        payload = f"cwo-bcc-hdfs test {suffix}\n"
        try:
            client.makedirs(run_dir)
            client.write(file_path, data=payload, encoding="utf-8", overwrite=True)
            with client.read(file_path, encoding="utf-8") as reader:
                read_back = reader.read()
            listing = client.list(run_dir)
            print(f"Wrote {file_path!r}, read back {read_back!r}, listing={listing}")
            assert read_back == payload
            assert "hello.txt" in listing
        finally:
            client.delete(run_dir, recursive=True)
        return {"directory": run_dir, "bytes": len(payload)}

    hdfs_roundtrip()
