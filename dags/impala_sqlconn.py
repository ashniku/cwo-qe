"""cdw-impala-sql — end-to-end CRUD DAG for Impala over CDW.

Multi-step trigger-only DAG driven by cwo-qe (see
tests/providers/test_cdw_sql_execution.py and
tests/providers/test_cdp_base_connector_execution.py (CDP Base / BCC).

Same shape as hive_sqlconn.py; differs only in dag_id and CONN_ID.
Impala uses the same partitioned-table + INSERT OVERWRITE PARTITION idiom
Hive does for updates.

Steps: make_names → create_db → create_table → insert_rows → read_rows →
check_row_count → update_row → read_after_update → check_updated_row →
drop_table → drop_db

The check_* tasks fail the run when the data read back is wrong, so a
silently empty insert or a no-op update cannot pass.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from airflow import DAG
from airflow.decorators import task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CONN_ID = "cdw-impala-sql"

with DAG(
    dag_id="cdw-impala-sql",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdw", "impala"],
    default_args={"retries": 1},
) as dag:

    @task
    def make_names() -> dict:
        suffix = uuid.uuid4().hex[:8]
        return {"db": f"cwoqe_e2e_{suffix}", "table": f"tbl_{suffix}"}

    names = make_names()

    _db = "{{ ti.xcom_pull(task_ids='make_names')['db'] }}"
    _tbl = "{{ ti.xcom_pull(task_ids='make_names')['table'] }}"

    create_db = SQLExecuteQueryOperator(
        task_id="create_db",
        conn_id=CONN_ID,
        sql=f"CREATE DATABASE IF NOT EXISTS {_db}",
    )

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=CONN_ID,
        sql=f"""
            CREATE TABLE IF NOT EXISTS {_db}.{_tbl} (
                a STRING,
                b INT
            )
            PARTITIONED BY (c INT)
        """,
    )

    insert_rows = SQLExecuteQueryOperator(
        task_id="insert_rows",
        conn_id=CONN_ID,
        sql=f"""
            INSERT INTO {_db}.{_tbl} PARTITION (c) VALUES
              ('alpha', 1, 10),
              ('beta',  2, 20)
        """,
    )

    read_rows = SQLExecuteQueryOperator(
        task_id="read_rows",
        conn_id=CONN_ID,
        sql=f"SELECT COUNT(*) FROM {_db}.{_tbl}",
        do_xcom_push=True,
    )

    @task(retries=0)
    def check_row_count(rows) -> int:
        count = int(list(rows)[0][0])
        print(f"read_rows returned {rows!r}")
        assert count == 2, f"expected 2 rows after insert, got {count}"
        return count

    row_count_ok = check_row_count(read_rows.output)

    update_row = SQLExecuteQueryOperator(
        task_id="update_row",
        conn_id=CONN_ID,
        sql=f"""
            INSERT OVERWRITE TABLE {_db}.{_tbl} PARTITION (c=10)
              SELECT 'alpha-updated', 99
        """,
    )

    read_after_update = SQLExecuteQueryOperator(
        task_id="read_after_update",
        conn_id=CONN_ID,
        sql=f"SELECT a, b FROM {_db}.{_tbl} WHERE c = 10",
        do_xcom_push=True,
    )

    @task(retries=0)
    def check_updated_row(rows) -> list:
        got = [[str(r[0]), int(r[1])] for r in rows]
        print(f"read_after_update returned {rows!r}")
        assert got == [["alpha-updated", 99]], (
            f"expected [['alpha-updated', 99]] in partition c=10, got {got}"
        )
        return got

    updated_row_ok = check_updated_row(read_after_update.output)

    drop_table = SQLExecuteQueryOperator(
        task_id="drop_table",
        conn_id=CONN_ID,
        trigger_rule="all_done",
        sql=f"DROP TABLE IF EXISTS {_db}.{_tbl}",
    )

    drop_db = SQLExecuteQueryOperator(
        task_id="drop_db",
        conn_id=CONN_ID,
        trigger_rule="all_done",
        sql=f"DROP DATABASE IF EXISTS {_db} CASCADE",
    )

    # fmt: off
    # pylint: disable=pointless-statement
    (
        names
        >> create_db
        >> create_table
        >> insert_rows
        >> read_rows
        >> row_count_ok
        >> update_row
        >> read_after_update
        >> updated_row_ok
        >> drop_table
        >> drop_db
    )
    # fmt: on
