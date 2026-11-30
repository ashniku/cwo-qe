"""kerberos-check — prove a CWO task has a Kerberos ticket.

For a CWO install that sets the Kerberos principal, keytab, and krb5.conf
and does not attach the Base Connector. The task container has the ticket
cache only. Passes when ``klist`` shows the Hive principal from the 7.3.2
or 7.1.9 base cluster.
"""

from __future__ import annotations

import re
import subprocess
from datetime import datetime

from airflow.sdk import DAG, task

PRINCIPALS = (
    "hive/ccycloud-1.dwx-bcc-732.root.comops.site@ROOT.COMOPS.SITE",
    "hive/ccycloud-1.dwx-bcc-719.root.comops.site@ROOT.COMOPS.SITE",
)


with DAG(
    dag_id="kerberos-check",
    description="Kerberos ticket for the 7.3.2 or 7.1.9 Hive principal",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["cwo-qe", "kerberos"],
) as dag:

    @task
    def klist() -> str:
        out = subprocess.run(["klist"], capture_output=True, text=True, check=False)
        print(out.stdout or out.stderr)
        assert out.returncode == 0, out.stderr or "klist failed"
        match = re.search(r"Default principal:\s*(\S+)", out.stdout)
        assert match, "klist did not report a default principal"
        principal = match.group(1)
        assert principal in PRINCIPALS, (
            f"principal {principal!r} is not one of {PRINCIPALS}"
        )
        return principal
