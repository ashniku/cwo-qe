"""Timezone-aware DAG for CAF-576 validation.

Scheduled in America/New_York. Tests verify timezone is respected
independent of [core] default_timezone.
"""

from __future__ import annotations

from airflow import DAG
from airflow.decorators import task
import pendulum

with DAG(
    dag_id="timezone_aware",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/New_York"),
    schedule="0 9 * * *",
    catchup=False,
    tags=["timezone", "validation"],
) as dag:

    @task
    def validate_tz():
        """Verify dag.timezone is America/New_York."""
        assert dag.timezone.name == "America/New_York", (
            f"expected America/New_York, got {dag.timezone.name}"
        )

    validate_tz()
