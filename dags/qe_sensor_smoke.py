"""dags/qe_sensor_smoke: consolidated sensor coverage in one DAG.

Backs tests/dags/test_sensor_smoke.py::test_sensor_smoke_dag_succeeds.
Chains the four sensor patterns customers actually ship, self-contained —
no second bundle DAG, no third-party service:

  file_sensor           Polls a file already shipped in the Git-sync
                         bundle (config/bundle_validation.yaml) — present
                         on every worker regardless of executor, so it
                         succeeds on first poke without a seed task.
  http_sensor            Polls this deployment's own Airflow API base URL
                         via the ``qe_sensor_smoke_http`` connection (created
                         by the test before triggering). That host is
                         fronted by Knox SSO, so a plain request can't
                         complete login — response_check only confirms the
                         target answers (status < 500), which is enough to
                         exercise the webhook/API-poll pattern.
  time_delta_sensor      Waits a few seconds past the run's logical date.
  external_task_sensor   Watches this same DAG's file_sensor task instance
                         (execution_delta=0) — exercises the cross-task
                         dependency pattern without a second bundle DAG.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.sensors.external_task import ExternalTaskSensor

_BUNDLE_FIXTURE = str(Path(__file__).parent / "config" / "bundle_validation.yaml")
_HTTP_CONN_ID = "qe_sensor_smoke_http"


def _target_answers(response, *_args, **_kwargs) -> bool:
    return response.status_code < 500


with DAG(
    dag_id="qe_sensor_smoke",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["sensors", "smoke"],
) as dag:

    file_sensor = FileSensor(
        task_id="file_sensor",
        filepath=_BUNDLE_FIXTURE,
        fs_conn_id="fs_default",
        poke_interval=5,
        timeout=60,
    )

    http_sensor = HttpSensor(
        task_id="http_sensor",
        http_conn_id=_HTTP_CONN_ID,
        endpoint="",
        response_check=_target_answers,
        poke_interval=5,
        timeout=60,
    )

    time_delta_sensor = TimeDeltaSensor(
        task_id="time_delta_sensor",
        delta=timedelta(seconds=5),
    )

    external_task_sensor = ExternalTaskSensor(
        task_id="external_task_sensor",
        external_dag_id=dag.dag_id,
        external_task_id="file_sensor",
        execution_delta=timedelta(0),
        allowed_states=["success"],
        poke_interval=5,
        timeout=60,
    )

    done = EmptyOperator(task_id="done")

    file_sensor >> http_sensor >> time_delta_sensor >> external_task_sensor >> done
