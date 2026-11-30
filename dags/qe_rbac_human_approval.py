"""dags/qe_rbac_human_approval: one approval task that waits for a person.

Backs the human-in-the-loop write check in
tests/security/test_rbac_least_privilege.py (user, operator and admin roles).
Each run creates one open request on ``wait_for_approval``; the test answers
it with "Approve" as the role under test and expects HTTP 200.

  wait_for_approval   ApprovalOperator (options "Approve" / "Reject") with no
                      assigned_users, so any caller whose role allows the
                      human-in-the-loop write may answer. A request can be
                      answered once (a second answer returns 409), so the
                      test triggers a fresh run per role.
  approved            Runs after "Approve"; skipped after "Reject".

Never scheduled. dagrun_timeout fails a run nobody answered, so abandoned
runs don't stay open on the engine.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.hitl import ApprovalOperator

with DAG(
    dag_id="qe_rbac_human_approval",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    dagrun_timeout=timedelta(hours=1),
    tags=["rbac", "human-approval", "qe"],
) as dag:

    wait_for_approval = ApprovalOperator(
        task_id="wait_for_approval",
        subject="QE RBAC check: approve this request",
        body="Answered automatically by the CWO RBAC least-privilege tests.",
    )

    approved = EmptyOperator(task_id="approved")

    wait_for_approval >> approved
