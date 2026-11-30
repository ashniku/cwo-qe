"""cdp-base-connector-impala-iceberg-test — Iceberg DDL/DML on CDP Base Impala.

Uses the same Airflow connection as ``cdw-impala-sql`` (GSSAPI + TLS + optional
``krb_host``). Impala on Runtime 7.1.x may accept ``STORED AS ICEBERG`` or
``STORED BY ICEBERG``; this DAG tries both, then insert/select and cleanup.

Prerequisites: ``cdw-impala-sql`` connection (see ``cdw-impala-sql`` / BCC docs).
"""

from __future__ import annotations

import uuid

from datetime import datetime

from airflow.hooks.base import BaseHook
from airflow.sdk import DAG, task


CONN_ID = "cdw-impala-sql"


def _impala_connect():
    from impala.dbapi import connect

    conn = BaseHook.get_connection(CONN_ID)
    extra = conn.extra_dejson or {}
    kwargs = dict(
        host=conn.host,
        port=conn.port,
        auth_mechanism=extra.get("auth_mechanism", "GSSAPI"),
        kerberos_service_name=extra.get("kerberos_service_name", "impala"),
        use_ssl=extra.get("use_ssl", True),
        ca_cert=extra.get("ca_cert"),
    )
    if extra.get("krb_host"):
        kwargs["krb_host"] = extra["krb_host"]
    return connect(**kwargs)


with DAG(
    dag_id="cdp-base-connector-impala-iceberg-test",
    description="Impala Iceberg create / insert / select on CDP Base (BCC Kerberos)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdp-base-connector", "impala", "iceberg", "kerberos"],
    default_args={"retries": 0},
) as dag:

    @task
    def iceberg_roundtrip() -> dict:
        suffix = uuid.uuid4().hex[:8]
        db = f"cwoqe_iceberg_{suffix}"
        table = f"t_{suffix}"
        conn = _impala_connect()
        cur = conn.cursor()
        try:
            cur.execute(f"CREATE DATABASE {db}")
            create_sqls = (
                f"CREATE TABLE {db}.{table} (id INT) STORED AS ICEBERG",
                f"CREATE TABLE {db}.{table} (id INT) STORED BY ICEBERG",
            )
            last_err = None
            for sql in create_sqls:
                try:
                    print(f"Trying: {sql}")
                    cur.execute(sql)
                    last_err = None
                    break
                except Exception as exc:  # noqa: BLE001 — try alternate Impala syntax
                    last_err = exc
                    print(f"Failed: {exc!r}")
            if last_err is not None:
                raise last_err
            cur.execute(f"INSERT INTO {db}.{table} VALUES (1)")
            cur.execute(f"SELECT id FROM {db}.{table}")
            rows = cur.fetchall()
            print(f"SELECT returned {rows!r}")
            assert rows == [(1,)], f"unexpected rows {rows!r}"
        finally:
            cur.execute(f"DROP TABLE IF EXISTS {db}.{table}")
            cur.execute(f"DROP DATABASE IF EXISTS {db} CASCADE")
            cur.close()
            conn.close()
        return {"database": db, "table": table, "rows": 1}

    iceberg_roundtrip()
