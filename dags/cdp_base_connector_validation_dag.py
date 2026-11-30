"""cdp-base-connector-validation — prove CWO tasks can run workloads on a CDP Base cluster.

Requires CWO deployed with a Cloudera Base Connector (BCC) dependency. Uses only what
CWO wires into every KubernetesExecutor task pod:

* ``CDP_BASE_CONNECTOR_CONFIG_DIR`` (``/etc/cdp-base-connector``) with the
  connector-published ``datalake-info``, ``hadoop-conf``, ``hive-conf`` and ``tls-pem``.
* A Kerberos ticket cache (``KRB5CCNAME``) kept fresh by the ``worker-kerberos``
  sidecar from the connector-published keytab.

No Airflow connections are needed. Each run:

  1. inspect_connector_config — mounted subdirectories, datalake info, Kerberos ticket
  2. hdfs_roundtrip           — WebHDFS (SPNEGO + TLS) mkdir / write / read / list / delete
  3. hive_roundtrip           — HiveServer2 (Kerberos + TLS) create db / table, insert
                                (runs a Tez job on YARN), select, drop

The HiveServer2 transport settings live in the connector's ``hive-on-tez-conf``, which
CWO does not mount into task pods, so they are exposed as DAG params.
"""

from __future__ import annotations

import re
import subprocess
import uuid
from datetime import datetime
from urllib.parse import urlparse

from airflow.sdk import DAG, Param, task

from helpers.cdp_base_connector import (
    CONFIG_DIR,
    TRUSTSTORE_PEM,
    site_props,
    webhdfs_urls,
)

HIVE_CONF = CONFIG_DIR / "hive-conf"


def _default_hs2_host() -> str:
    uris = site_props(HIVE_CONF / "hive-site.xml")["hive.metastore.uris"]
    return urlparse(uris.split(",")[0]).hostname or ""


with DAG(
    dag_id="cdp-base-connector-validation",
    description=(
        "HDFS and Hive workloads on CDP Base via Cloudera Base Connector"
    ),
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdp-base-connector", "hdfs", "hive", "kerberos"],
    params={
        "hs2_host": Param(
            "",
            type="string",
            description="HiveServer2 host; empty = first Hive Metastore host",
        ),
        "hs2_port": Param(10001, type="integer"),
        "hs2_transport": Param("http", enum=["http", "binary"]),
        "hs2_http_path": Param("cliservice", type="string"),
        "hdfs_base_dir": Param("/tmp/cwo-bcc-validation", type="string"),
    },
) as dag:

    @task
    def inspect_connector_config() -> dict:
        assert CONFIG_DIR.is_dir(), (
            f"{CONFIG_DIR} is not mounted; deploy CWO with a Base Connector"
        )
        subdirs = {
            d.name: sorted(f.name for f in d.iterdir())
            for d in sorted(CONFIG_DIR.iterdir())
            if d.is_dir()
        }
        for name, files in subdirs.items():
            print(f"{CONFIG_DIR / name}: {files}")
        required_files = (
            "hadoop-conf/core-site.xml",
            "hadoop-conf/hdfs-site.xml",
            "hive-conf/hive-site.xml",
        )
        for required in required_files:
            assert (CONFIG_DIR / required).is_file(), f"missing {CONFIG_DIR / required}"
        assert TRUSTSTORE_PEM.is_file(), f"missing {TRUSTSTORE_PEM}"

        datalake_dir = CONFIG_DIR / "datalake-info"
        # ConfigMap mounts also contain hidden ``..data`` / ``..<timestamp>`` dirs.
        datalake = {
            f.name: f.read_text(encoding="utf-8").strip()
            for f in datalake_dir.iterdir()
            if f.is_file() and not f.name.startswith(".")
        }
        print(f"datalake-info: {datalake}")

        klist = subprocess.run(["klist"], capture_output=True, text=True, check=False)
        print(klist.stdout or klist.stderr)
        assert klist.returncode == 0, (
            "no Kerberos ticket in KRB5CCNAME; check worker-kerberos sidecar"
        )
        principal = re.search(r"Default principal:\s*(\S+)", klist.stdout)
        return {"datalake": datalake, "principal": principal.group(1) if principal else None}

    @task
    def hdfs_roundtrip(**context) -> dict:
        import requests
        from hdfs.ext.kerberos import KerberosClient

        session = requests.Session()
        session.trust_env = False
        session.verify = str(TRUSTSTORE_PEM)
        urls = webhdfs_urls()
        print(f"WebHDFS endpoints: {urls}")
        client = KerberosClient(";".join(urls), mutual_auth="OPTIONAL", session=session)

        run_dir = f"{context['params']['hdfs_base_dir']}/{uuid.uuid4().hex[:8]}"
        path = f"{run_dir}/hello.txt"
        payload = f"written by CWO task {context['ti'].task_id} run {context['run_id']}\n"
        try:
            client.makedirs(run_dir)
            client.write(path, data=payload, encoding="utf-8", overwrite=True)
            with client.read(path, encoding="utf-8") as reader:
                read_back = reader.read()
            listing = client.list(run_dir)
            print(f"hdfs://{path} -> {read_back!r}; listing {run_dir}: {listing}")
            assert read_back == payload
            assert "hello.txt" in listing
        finally:
            client.delete(run_dir, recursive=True)
        return {"path": path, "bytes": len(payload)}

    @task
    def hive_roundtrip(**context) -> dict:
        from impala.dbapi import connect

        params = context["params"]
        host = params["hs2_host"] or _default_hs2_host()
        use_http = params["hs2_transport"] == "http"
        print(f"HiveServer2: {host}:{params['hs2_port']} transport={params['hs2_transport']}")
        conn = connect(
            host=host,
            port=params["hs2_port"],
            auth_mechanism="GSSAPI",
            kerberos_service_name="hive",
            use_ssl=True,
            ca_cert=str(TRUSTSTORE_PEM),
            use_http_transport=use_http,
            http_path=params["hs2_http_path"] if use_http else "",
        )
        db = f"cwo_bcc_{uuid.uuid4().hex[:8]}"
        cursor = conn.cursor()
        try:
            cursor.execute(f"CREATE DATABASE {db}")
            cursor.execute(f"CREATE TABLE {db}.events (id INT, name STRING)")
            cursor.execute(f"INSERT INTO {db}.events VALUES (1, 'alpha'), (2, 'beta')")
            cursor.execute(f"SELECT COUNT(*), MAX(name) FROM {db}.events")
            count, max_name = cursor.fetchone()
            print(f"{db}.events -> count={count}, max(name)={max_name}")
            assert (count, max_name) == (2, "beta")
        finally:
            cursor.execute(f"DROP DATABASE IF EXISTS {db} CASCADE")
            cursor.close()
            conn.close()
        return {"database": db, "rows": count}

    # pylint: disable=pointless-statement
    inspect_connector_config() >> [hdfs_roundtrip(), hive_roundtrip()]
