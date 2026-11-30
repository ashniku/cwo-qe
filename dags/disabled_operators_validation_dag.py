"""
DAG: disabled_operators_validation

Purpose:
    Validate that ``TriggerDagRunOperator`` is correctly disabled via
    the CWO ``disabledOperators`` setting.

Configuration Under Test:

    disabledOperators=airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator

Expected Result:

    This DAG should fail to parse (or appear in Import Errors) whenever
    ``TriggerDagRunOperator`` is present in the disabled operators
    configuration.

    If the DAG imports successfully, then the disabled-operator
    enforcement is not working as expected.

Why TriggerDagRunOperator:

    ``disabledOperators`` is enforced at Python import time, not at
    runtime. Blocking an operator from ``apache-airflow-providers-cncf-kubernetes``
    (e.g. ``KubernetesPodOperator`` or ``KubernetesPatchJobOperator``)
    cascades — the cncf modules cross-reference each other at load
    time, so blocking one poisons the whole provider and breaks
    unrelated K8s operator tests downstream. ``TriggerDagRunOperator``
    lives in ``apache-airflow-providers-standard`` and its module has
    no reverse dependencies, so it can be blocked without collateral
    damage to any other operator tests.

Notes:

    This DAG is intended only for validation of the disabled operators
    feature and should never be scheduled in production.
"""

from __future__ import annotations

import pendulum

from airflow import DAG
from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator,
)


with DAG(
    dag_id="disabled_operators_validation",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["validation", "disabled-operators"],
    doc_md="""
# Disabled Operators Validation

## Objective

Validate that `TriggerDagRunOperator` cannot be used when it is
listed in `disabledOperators`.

## Expected Outcome

This DAG should **fail during DAG parsing** if operator disabling is
functioning correctly.

If this DAG imports successfully, the validation has failed.
""",
) as dag:

    validate_trigger_dagrun = TriggerDagRunOperator(
        task_id="validate_trigger_dagrun",
        trigger_dag_id="tutorial_dag",
    )
