"""cdp-base-connector-spark-yarn-test — PySpark Pi on YARN via BCC mounts.

Submits ``spark-submit --master yarn --deploy-mode cluster`` from a CWO task pod
using the Hadoop/YARN configuration published by the Base Connector — no Cloudera
Manager download step. The BCC ``spark-conf`` is deliberately not used: it points
``spark.yarn.jars`` at the cluster's Spark 2 jars, so the Apache Spark 3.5 client
uploads its own jars instead.

Prerequisites
-------------
* CWO deployed with BCC; task pods mount ``/etc/cdp-base-connector/hadoop-conf``.
* Kerberos ticket from the ``worker-kerberos`` sidecar (same as Hive/Impala tests).
* Airflow connection ``spark_yarn``:

  * Connection Type: **Spark**
  * Host: ``yarn``
  * Extra: ``{"deploy-mode": "cluster"}``

Cluster mode is required: Base NodeManagers cannot reach a driver inside the
task pod. Base hosts default ``python`` to 2.7, which cannot run PySpark 3.5, so
the ``pyspark_python`` param pins the interpreter for driver and executors
(must exist on every NodeManager and be Python >= 3.8).

If ``spark-submit`` is not in the CWO image, this DAG downloads Apache Spark
3.5.4 client binaries to ``/tmp`` (same fallback as ``spark_on_yarn_dag``).

Proof: CM → YARN → Applications for ``cwo-bcc-python-pi``; ``Pi is roughly``
appears in the ApplicationMaster stdout (``yarn logs -applicationId …``).
"""

from __future__ import annotations

import os
import shutil
import stat
import tempfile
from datetime import datetime

import requests
from airflow.providers.apache.spark.hooks.spark_submit import SparkSubmitHook
from airflow.sdk import DAG, Param, task

from helpers.cdp_base_connector import assert_bcc_mounts, export_hadoop_env

SPARK_CONN_ID = "spark_yarn"


def _ensure_spark_binary() -> str:
    for cmd in ("spark-submit", "spark3-submit"):
        path_binary = shutil.which(cmd)
        if path_binary:
            return path_binary
    for path in ("/opt/spark/bin/spark-submit", "/usr/bin/spark-submit"):
        if os.path.exists(path):
            return path

    tmp_spark_dir = "/tmp/spark_client"
    spark_submit_path = os.path.join(
        tmp_spark_dir, "spark-3.5.4-bin-hadoop3", "bin", "spark-submit",
    )
    if os.path.exists(spark_submit_path):
        return spark_submit_path

    os.makedirs(tmp_spark_dir, exist_ok=True)
    tgz_path = os.path.join(tmp_spark_dir, "spark.tgz")
    url = "https://archive.apache.org/dist/spark/spark-3.5.4/spark-3.5.4-bin-hadoop3.tgz"
    response = requests.get(url, stream=True, timeout=300)
    response.raise_for_status()
    with open(tgz_path, "wb") as fp:
        for chunk in response.iter_content(chunk_size=8192):
            fp.write(chunk)
    shutil.unpack_archive(tgz_path, tmp_spark_dir)
    os.remove(tgz_path)
    st = os.stat(spark_submit_path)
    os.chmod(spark_submit_path, st.st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return spark_submit_path


def _write_pi_script() -> str:
    tmp_dir = tempfile.mkdtemp(prefix="cwo-bcc-spark-")
    script_path = os.path.join(tmp_dir, "pi.py")
    script_path_obj = script_path
    content = """
import sys
from random import random
from pyspark.sql import SparkSession

if __name__ == "__main__":
    spark = SparkSession.builder.appName("cwo-bcc-python-pi").getOrCreate()
    partitions = 2
    n = 100000 * partitions

    def inside(_):
        x = random() * 2 - 1
        y = random() * 2 - 1
        return 1 if x * x + y * y <= 1 else 0

    count = (
        spark.sparkContext.parallelize(range(1, n + 1), partitions)
        .map(inside)
        .reduce(lambda a, b: a + b)
    )
    print(f"Pi is roughly {4.0 * count / n}")
    if len(sys.argv) > 1:
        lines = spark.read.text(sys.argv[1]).count()
        print(f"Read {lines} lines from {sys.argv[1]}")
    spark.stop()
    sys.exit(0)
""".strip()
    with open(script_path_obj, "w", encoding="utf-8") as fp:
        fp.write(content)
    return script_path


with DAG(
    dag_id="cdp-base-connector-spark-yarn-test",
    description="PySpark on YARN using BCC-published Hadoop/Spark configuration",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdp-base-connector", "spark", "yarn", "kerberos"],
    default_args={"retries": 0},
    params={
        "pyspark_python": Param("/usr/bin/python3.11", type="string"),
        # Optional HDFS file to read, e.g. one inside an encryption zone
        # (needs a KMS delegation token obtained at submit time).
        "input_path": Param("", type="string"),
    },
) as dag:

    @task
    def submit_spark_pi_on_yarn(**context) -> dict:
        assert_bcc_mounts()
        conf_env = export_hadoop_env()
        # BCC spark-conf targets the cluster's Spark 2 (spark.yarn.jars, Atlas
        # listeners); loading it with the Spark 3.5 client breaks the AM.
        conf_env.pop("SPARK_CONF_DIR", None)
        os.environ.pop("SPARK_CONF_DIR", None)
        for key, value in conf_env.items():
            os.environ[key] = value

        pyspark_python = context["params"]["pyspark_python"]
        input_path = context["params"]["input_path"]
        spark_binary = _ensure_spark_binary()
        script_path = _write_pi_script()
        print(
            f"spark-submit={spark_binary!r} env={conf_env} "
            f"pyspark_python={pyspark_python!r}"
        )

        try:
            hook = SparkSubmitHook(
                conn_id=SPARK_CONN_ID,
                deploy_mode="cluster",
                env_vars=conf_env,
                conf={
                    "spark.master": "yarn",
                    "spark.pyspark.python": pyspark_python,
                    "spark.pyspark.driver.python": pyspark_python,
                    "spark.yarn.appMasterEnv.PYSPARK_PYTHON": pyspark_python,
                    "spark.executorEnv.PYSPARK_PYTHON": pyspark_python,
                },
                name="cwo-bcc-python-pi",
                application_args=[input_path] if input_path else None,
                spark_binary=spark_binary,
                verbose=True,
            )
            hook.submit(application=script_path)
        finally:
            shutil.rmtree(os.path.dirname(script_path), ignore_errors=True)

        return {"app_name": "cwo-bcc-python-pi", "spark_binary": spark_binary}

    submit_spark_pi_on_yarn()
