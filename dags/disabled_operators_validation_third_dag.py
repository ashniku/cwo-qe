"""
DAG: disabled_operators_validation_third

Purpose:
    Validate that the entry after a spaced comma in ``disabledOperators`` is
    enforced. Paired with ``disabled_operators_validation`` (first entry) and
    ``disabled_operators_validation_multi`` (unspaced second entry).

Configuration Under Test:

    disabledOperators=TriggerDagRunOperator,LatestOnlyOperator, DateTimeSensor

Expected Result:

    This DAG should fail to parse whenever ``DateTimeSensor`` is in the
    disabled operators configuration. If it imports successfully, the entry
    after the spaced comma was not enforced.

Why DateTimeSensor:

    No DAG or test in this repo uses it (checked across dags/, tests/ and
    utils/), and no live DAG on cwo-bhola used it when checked.

Notes:

    For validation of the disabled operators feature only. Never schedule
    in production.
"""

from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.providers.standard.sensors.date_time import DateTimeSensor

with DAG(
    dag_id="disabled_operators_validation_third",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["validation", "disabled-operators"],
    doc_md="""
# Disabled Operators Validation (spaced entry)

## Objective

Validate that `DateTimeSensor` cannot be used when it is listed in
`disabledOperators` after a spaced comma, e.g.
`TriggerDagRunOperator,LatestOnlyOperator, DateTimeSensor`.

## Expected Outcome

This DAG should **fail during DAG parsing** if operator disabling is
functioning correctly.

If this DAG imports successfully, the validation has failed.
""",
) as dag:

    validate_date_time_sensor = DateTimeSensor(
        task_id="validate_date_time_sensor",
        target_time=pendulum.datetime(2024, 1, 1, tz="UTC"),
    )
