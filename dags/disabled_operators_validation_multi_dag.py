"""
DAG: disabled_operators_validation_multi

Purpose:
    Validate that every entry of a spaced ``disabledOperators`` list is
    enforced. Paired with ``disabled_operators_validation`` (first entry)
    and ``disabled_operators_validation_third`` (spaced entry).

Configuration Under Test:

    disabledOperators=TriggerDagRunOperator,LatestOnlyOperator, DateTimeSensor

Expected Result:

    This DAG should fail to parse whenever ``LatestOnlyOperator`` is in
    the disabled operators configuration. If it imports successfully, the
    operator was not enforced.

Why LatestOnlyOperator:

    No DAG in this bundle or on the deployment uses it, and its module
    (``airflow.providers.standard.operators.latest_only``) has no reverse
    dependencies, so blocking it has no collateral damage.

Notes:

    For validation of the disabled operators feature only. Never schedule
    in production.
"""

from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.providers.standard.operators.latest_only import LatestOnlyOperator

with DAG(
    dag_id="disabled_operators_validation_multi",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["validation", "disabled-operators"],
    doc_md="""
# Disabled Operators Validation (second entry)

## Objective

Validate that `LatestOnlyOperator` cannot be used when it is listed in
`disabledOperators`, e.g. `TriggerDagRunOperator,LatestOnlyOperator, DateTimeSensor`.

## Expected Outcome

This DAG should **fail during DAG parsing** if operator disabling is
functioning correctly.

If this DAG imports successfully, the validation has failed.
""",
) as dag:

    validate_latest_only = LatestOnlyOperator(task_id="validate_latest_only")
