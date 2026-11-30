"""
DAG: worker_resources_validation_dag_level

Purpose:
    Check that a DAG-level default_args executor_config reaches every task's
    worker pod, and that a task-level override replaces it for that task.

Configuration Under Test:

    default_args executor_config pod_override (200m CPU, 1024Mi memory).
    task_override_wins sets its own pod_override (500m CPU, 2Gi memory).

Expected Result:

    Both tasks sleep long enough for the test to read their worker pods.
    inherits_dag_level gets the DAG-level resources and task_override_wins
    gets its own.

Notes:

    For validation of worker pod resource overrides only. Never schedule in
    production.
"""

from __future__ import annotations

import time

import pendulum
from airflow import DAG
from airflow.decorators import task
from kubernetes.client import models as k8s

_HOLD_SEC = 90


def _pod_override(cpu: str, memory: str) -> dict:
    return {
        "pod_override": k8s.V1Pod(
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(
                        name="base",
                        resources=k8s.V1ResourceRequirements(
                            requests={"cpu": cpu, "memory": memory},
                            limits={"cpu": cpu, "memory": memory},
                        ),
                    )
                ]
            )
        )
    }


_DAG_LEVEL = _pod_override(cpu="200m", memory="1024Mi")
_TASK_LEVEL = _pod_override(cpu="500m", memory="2Gi")

with DAG(
    dag_id="worker_resources_validation_dag_level",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["validation", "worker-resources"],
    default_args={"executor_config": _DAG_LEVEL},
    doc_md="""
# Worker Resources Validation (DAG level)

`inherits_dag_level` takes the DAG-level `default_args` `executor_config`.
`task_override_wins` sets its own `pod_override`, which must replace the
DAG-level value. Both tasks sleep so their worker pods can be read while
they run.
""",
):

    @task
    def inherits_dag_level() -> None:
        time.sleep(_HOLD_SEC)

    @task(executor_config=_TASK_LEVEL)
    def task_override_wins() -> None:
        time.sleep(_HOLD_SEC)

    inherits_dag_level()
    task_override_wins()
