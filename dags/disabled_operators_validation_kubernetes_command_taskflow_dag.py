"""
DAG: disabled_operators_validation_kubernetes_command_taskflow

Purpose:
    Validate that the ``@task.kubernetes_cmd`` TaskFlow decorator is enforced
    by the disabled operators policy.

Configuration Under Test:

    disabledOperators=_KubernetesCmdDecoratedOperator

Expected Result:

    This DAG should fail to parse (or appear in Import Errors) whenever
    ``_KubernetesCmdDecoratedOperator`` is in the disabled operators
    configuration. If it imports successfully, the TaskFlow decorator bypasses
    the policy.

Notes:

    For validation of the disabled operators feature only. Never schedule
    in production.
"""

from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.decorators import task

with DAG(
    dag_id="disabled_operators_validation_kubernetes_command_taskflow",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["validation", "disabled-operators"],
    doc_md="""
# Disabled Operators Validation (Kubernetes command TaskFlow)

## Objective

Validate that `@task.kubernetes_cmd` cannot be used when its operator class
`_KubernetesCmdDecoratedOperator` is listed in `disabledOperators`.

## Expected Outcome

This DAG should **fail during DAG parsing** if operator disabling is
functioning correctly.

If this DAG imports successfully, the validation has failed.
""",
) as dag:

    @task.kubernetes_cmd(
        image="docker.io/library/python:3.12-slim",
        name="validate-kubernetes-command-taskflow",
        in_cluster=True,
    )
    def validate_kubernetes_command_taskflow() -> list[str]:
        return ["echo", "should never run"]

    validate_kubernetes_command_taskflow()
