"""
DAG: worker_resources_validation

Purpose:
    Check that a task-level executor_config pod_override reaches the worker
    pod, and that a task without one gets the deployment defaults.

Configuration Under Test:

    executor_config pod_override on override_resources. default_resources
    has no override.

Expected Result:

    Both tasks sleep long enough for the test to read their worker pods. The
    test compares each pod's requests and limits with the expected values.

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

_TASK_OVERRIDE = {
    "pod_override": k8s.V1Pod(
        spec=k8s.V1PodSpec(
            containers=[
                k8s.V1Container(
                    name="base",
                    resources=k8s.V1ResourceRequirements(
                        requests={"cpu": "200m", "memory": "1024Mi"},
                        limits={"cpu": "200m", "memory": "1024Mi"},
                    ),
                )
            ]
        )
    )
}

with DAG(
    dag_id="worker_resources_validation",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["validation", "worker-resources"],
    doc_md="""
# Worker Resources Validation

`override_resources` sets a task-level `executor_config` `pod_override`.
`default_resources` sets nothing and must get the deployment defaults.
Both tasks sleep so their worker pods can be read while they run.
""",
):

    @task(executor_config=_TASK_OVERRIDE)
    def override_resources() -> None:
        time.sleep(_HOLD_SEC)

    @task
    def default_resources() -> None:
        time.sleep(_HOLD_SEC)

    override_resources()
    default_resources()
