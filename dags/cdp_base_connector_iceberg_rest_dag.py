"""cdp-base-connector-iceberg-rest-test — Iceberg REST catalog (Polaris) via IcebergHook.

Airflow connection ``iceberg_default`` (product doc pattern):

* Connection Type: ``Iceberg``
* Catalog URI (Host): REST catalog URL, e.g. ``https://<polaris-host>:8181/api/catalog/v1``
* Client ID / Client Secret (Login / Password): OAuth client credentials
* Extra: ``{"type": "rest", "warehouse": "<catalog>", "scope": "PRINCIPAL_ROLE:ALL",
  "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"}``

``IcebergHook.get_conn()`` returns a pyiceberg catalog (provider >= 2.0); the
task lists its namespaces.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.apache.iceberg.hooks.iceberg import IcebergHook
from airflow.sdk import DAG, task

CONN_ID = "iceberg_default"

with DAG(
    dag_id="cdp-base-connector-iceberg-rest-test",
    description="List namespaces on an Iceberg REST catalog using IcebergHook",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "cdp-base-connector", "iceberg"],
    default_args={"retries": 0},
) as dag:

    @task
    def iceberg_rest_list_namespaces() -> dict:
        catalog = IcebergHook(iceberg_conn_id=CONN_ID).get_conn()
        namespaces = [".".join(ns) for ns in catalog.list_namespaces()]
        print(f"Catalog {catalog.name!r}: {len(namespaces)} namespaces {namespaces}")
        return {"namespaces": namespaces}

    iceberg_rest_list_namespaces()
