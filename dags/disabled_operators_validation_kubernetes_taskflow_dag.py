"""
DAG: disabled_operators_validation_kubernetes_taskflow

Purpose:
    Validate that the ``@task.kubernetes`` TaskFlow decorator is enforced by
    the disabled operators policy.

Configuration Under Test:

    disabledOperators=_KubernetesDecoratedOperator

Expected Result:

    This DAG should fail to parse (or appear in Import Errors) whenever
    ``_KubernetesDecoratedOperator`` is in the disabled operators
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
    dag_id="disabled_operators_validation_kubernetes_taskflow",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["validation", "disabled-operators"],
    doc_md="""
# Disabled Operators Validation (Kubernetes TaskFlow)

## Objective

Validate that `@task.kubernetes` cannot be used when its operator class
`_KubernetesDecoratedOperator` is listed in `disabledOperators`.

## Expected Outcome

This DAG should **fail during DAG parsing** if operator disabling is
functioning correctly.

If this DAG imports successfully, the validation has failed.
""",
) as dag:

    @task.kubernetes(
        image="docker.io/library/python:3.12-slim",
        name="validate-kubernetes-taskflow",
        in_cluster=True,
    )
    def validate_kubernetes_taskflow() -> None:
        print("should never run")

    validate_kubernetes_taskflow()
