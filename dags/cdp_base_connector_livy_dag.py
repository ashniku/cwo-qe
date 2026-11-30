"""cdp-base-connector-livy-test — submit PySpark via Livy to YARN on CDP Base.

Livy expects the application file on HDFS (or on the Livy host). This DAG:

1. Writes a tiny PySpark script to HDFS under ``/tmp/cwo-bcc-livy-<suffix>/`` using
   WebHDFS + the task pod Kerberos ticket (BCC ``hadoop-conf`` / truststore).
2. Submits a Livy batch session pointing at that ``hdfs://`` path.

Prerequisites
-------------
* BCC mounts + Kerberos (same as other BCC DAGs).
* A reachable **Livy** server for the Base cluster (CM → Spark / Livy gateway host:port).
* Airflow connection ``livy_default``:

  * Connection Type: **HTTP**
  * Host: Livy hostname (no scheme)
  * Port: ``8998`` (or your Knox/gateway port)
  * Schema: ``https`` when Livy uses TLS
  * Login / Password: leave empty on Kerberized Base; the DAG passes
    ``HTTPKerberosAuth`` via ``livy_conn_auth_type`` (same ticket as WebHDFS).
    Use login/password only if your gateway requires HTTP basic auth instead.

Optional connection Extra (example TLS trust):

``{"verify": "/etc/cdp-base-connector/tls-pem/truststore.pem"}``

Proof: Livy UI / CM → YARN → application for the batch name ``cwo-bcc-livy-pi-*``.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from airflow.providers.apache.livy.operators.livy import LivyOperator
from airflow.sdk import DAG, Param, task

from helpers.cdp_base_connector import (
    assert_bcc_mounts,
    bcc_truststore_env,
    hdfs_uri_for,
    kerberos_hdfs_client,
    livy_kerberos_auth_type,
)

LIVY_CONN_ID = "livy_default"
PYSPARK_PYTHON = "/usr/bin/python3.11"


class BccLivyOperator(LivyOperator):
    """LivyOperator that trusts the BCC truststore despite CWO's REQUESTS_CA_BUNDLE."""

    def execute(self, context):
        with bcc_truststore_env():
            return super().execute(context)


_PI_SCRIPT = """
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("cwo-bcc-livy-pi").getOrCreate()
count = spark.range(100).count()
print(f"cwo-bcc-livy row count={count}")
spark.stop()
""".strip()


with DAG(
    dag_id="cdp-base-connector-livy-test",
    description="PySpark batch via Livy on CDP Base (script staged on HDFS first)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdp-base-connector", "livy", "spark", "yarn", "kerberos"],
    params={
        "hdfs_base_dir": Param("/tmp/cwo-bcc-livy", type="string"),
    },
    default_args={"retries": 0},
) as dag:

    @task
    def stage_pi_on_hdfs(**context) -> dict:
        assert_bcc_mounts()
        suffix = uuid.uuid4().hex[:8]
        base = context["params"]["hdfs_base_dir"].rstrip("/")
        run_dir = f"{base}/{suffix}"
        script_hdfs_path = f"{run_dir}/pi.py"
        client = kerberos_hdfs_client()
        try:
            client.makedirs(run_dir)
            client.write(
                script_hdfs_path,
                data=_PI_SCRIPT,
                encoding="utf-8",
                overwrite=True,
            )
        except Exception:
            client.delete(run_dir, recursive=True)
            raise
        uri = hdfs_uri_for(script_hdfs_path)
        print(f"Staged Livy application at {uri}")
        return {"uri": uri, "run_dir": run_dir}

    @task(trigger_rule="all_done")
    def cleanup_hdfs_staging(stage_info: dict | None) -> None:
        if not stage_info or not stage_info.get("run_dir"):
            return
        kerberos_hdfs_client().delete(stage_info["run_dir"], recursive=True)

    stage_info = stage_pi_on_hdfs()

    livy_pi = BccLivyOperator(
        task_id="livy_submit_pi",
        livy_conn_id=LIVY_CONN_ID,
        livy_conn_auth_type=livy_kerberos_auth_type(),
        file="{{ ti.xcom_pull(task_ids='stage_pi_on_hdfs')['uri'] }}",
        name="cwo-bcc-livy-pi-{{ ts_nodash }}",
        # spark.master / spark.submit.deployMode are Livy server defaults (blacklisted in conf).
        # Base hosts default python to 2.7, which cannot run PySpark 3.
        conf={
            "spark.pyspark.python": PYSPARK_PYTHON,
            "spark.pyspark.driver.python": PYSPARK_PYTHON,
            "spark.yarn.appMasterEnv.PYSPARK_PYTHON": PYSPARK_PYTHON,
            "spark.executorEnv.PYSPARK_PYTHON": PYSPARK_PYTHON,
        },
        polling_interval=15,
    )

    cleanup = cleanup_hdfs_staging(stage_info)

    # pylint: disable=pointless-statement
    stage_info >> livy_pi >> cleanup
