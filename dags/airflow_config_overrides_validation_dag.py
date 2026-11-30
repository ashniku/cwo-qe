"""
DAG: airflow_config_overrides_validation

Purpose:
    Check that the AWC wizard's Airflow Config Overrides reach a task pod.

Configuration Under Test:

    dag_run.conf["expected"] holds [section, key, value] triples. The task
    reads each one with airflow.configuration.conf.

Expected Result:

    The task succeeds when every triple matches. Otherwise it fails and
    lists each mismatch.

Notes:

    For validation of the config overrides feature only. Never schedule in
    production.
"""

from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.configuration import conf
from airflow.decorators import task


def _matches(actual: str, expected: str) -> bool:
    try:
        return float(actual) == float(expected)
    except ValueError:
        return actual.casefold() == expected.casefold()


with DAG(
    dag_id="airflow_config_overrides_validation",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["validation", "config-overrides"],
    doc_md="""
# Airflow Config Overrides Validation

Reads each `[section, key, value]` in `dag_run.conf["expected"]` through
`airflow.configuration.conf` inside a task pod. Fails and lists every
mismatch.
""",
):

    @task
    def validate_config_overrides(**context) -> None:
        mismatches = []
        for section, key, expected in context["dag_run"].conf["expected"]:
            actual = conf.get(section, key)
            if not _matches(actual, expected):
                mismatches.append(f"{section}.{key}: {actual!r} != {expected!r}")
        if mismatches:
            raise AssertionError("; ".join(mismatches))

    validate_config_overrides()
