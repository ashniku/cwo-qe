"""cdp-base-connector-hdfs-datahub-test — WebHDFS roundtrip on a Data Hub cluster via Knox.

Airflow connection ``webhdfs_datahub`` (create via API; the UI drops Schema):

* Connection Type: Apache WebHDFS
* Host: Data Hub Knox gateway host, Port: ``443``
* Schema: Knox topology path, e.g. ``datahub-test/cdp-proxy-api``
* Login / Password: workload user credentials
* Extra: ``{"use_ssl": true}`` (add ``"verify"`` for a private CA)

Uses ``WebHDFSHook`` exactly as documented. On a CWO with the CDP Base
Connector, ``[core] security = kerberos`` makes the hook return a
``KerberosClient`` that replaces the Knox login/password with SPNEGO; a
401 from Knox here is that product behaviour, not a test problem.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook
from airflow.sdk import DAG, Param, task

CONN_ID = "webhdfs_datahub"

with DAG(
    dag_id="cdp-base-connector-hdfs-datahub-test",
    description="WebHDFS mkdir/write/read/list/delete on Data Hub through Knox",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdp-base-connector", "hdfs", "webhdfs", "datahub"],
    params={"hdfs_base_dir": Param("/tmp/cwo-datahub-hdfs", type="string")},
    default_args={"retries": 0},
) as dag:

    @task
    def hdfs_roundtrip(**context) -> dict:
        client = WebHDFSHook(webhdfs_conn_id=CONN_ID).get_conn()
        suffix = uuid.uuid4().hex[:8]
        run_dir = f"{context['params']['hdfs_base_dir'].rstrip('/')}/{suffix}"
        file_path = f"{run_dir}/hello.txt"
        payload = f"cwo-datahub-hdfs test {suffix}\n"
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
