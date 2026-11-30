"""Shared helpers for CDP Base Connector (BCC) QE DAGs."""

from __future__ import annotations

import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlparse

CONFIG_DIR = Path(os.environ.get("CDP_BASE_CONNECTOR_CONFIG_DIR", "/etc/cdp-base-connector"))
HADOOP_CONF = CONFIG_DIR / "hadoop-conf"
SPARK_CONF = CONFIG_DIR / "spark-conf"
TRUSTSTORE_PEM = CONFIG_DIR / "tls-pem" / "truststore.pem"


@contextmanager
def bcc_truststore_env() -> Iterator[None]:
    """Point requests/curl CA env vars at the BCC truststore for the duration of a task.

    CWO's platform-trust entrypoint exports REQUESTS_CA_BUNDLE, and ``requests`` lets that
    variable override ``session.verify``, so hook/operator sessions that only set ``verify``
    from the connection extra never trust the Base cluster CA.
    """
    names = ("REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE")
    saved = {name: os.environ.get(name) for name in names}
    if TRUSTSTORE_PEM.is_file():
        for name in names:
            os.environ[name] = str(TRUSTSTORE_PEM)
    try:
        yield
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def assert_bcc_mounts(*, require_spark: bool = False) -> None:
    """Fail fast when the task pod is missing BCC-published config."""
    assert CONFIG_DIR.is_dir(), f"{CONFIG_DIR} is not mounted; deploy CWO with a Base Connector"
    for rel in ("hadoop-conf/core-site.xml", "hadoop-conf/yarn-site.xml"):
        assert (CONFIG_DIR / rel).is_file(), f"missing {CONFIG_DIR / rel}"
    if require_spark:
        assert SPARK_CONF.is_dir(), f"missing {SPARK_CONF}; spark-conf not published by connector"


def export_hadoop_env() -> dict[str, str]:
    """Return env vars for ``spark-submit`` / YARN clients using BCC mounts."""
    assert_bcc_mounts()
    env = {
        "HADOOP_CONF_DIR": str(HADOOP_CONF),
        "YARN_CONF_DIR": str(HADOOP_CONF),
    }
    if SPARK_CONF.is_dir():
        env["SPARK_CONF_DIR"] = str(SPARK_CONF)
    return env


def site_props(path: Path) -> dict[str, str]:
    text = path.read_text(encoding="utf-8")
    return {
        name.strip(): value.strip()
        for name, value in re.findall(r"<name>(.*?)</name>\s*<value>(.*?)</value>", text, re.S)
    }


def _namenode_address(hdfs: dict[str, str], suffix: str, https: bool) -> str:
    if not https:
        return hdfs[f"dfs.namenode.http-address{suffix}"]
    # CM publishes non-HA HTTPS under the deprecated alias dfs.https.address.
    keys = [f"dfs.namenode.https-address{suffix}"] + ([] if suffix else ["dfs.https.address"])
    for key in keys:
        if hdfs.get(key):
            return hdfs[key]
    raise KeyError(f"dfs.http.policy=HTTPS_ONLY but none of {keys} in published hdfs-site.xml")


def webhdfs_urls() -> list[str]:
    core = site_props(HADOOP_CONF / "core-site.xml")
    hdfs = site_props(HADOOP_CONF / "hdfs-site.xml")
    default_fs = urlparse(core["fs.defaultFS"])
    nameservice = default_fs.netloc
    https = hdfs.get("dfs.http.policy", "HTTP_ONLY") == "HTTPS_ONLY"
    scheme = "https" if https else "http"
    namenodes = hdfs.get(f"dfs.ha.namenodes.{nameservice}")
    if namenodes:
        addresses = [
            _namenode_address(hdfs, f".{nameservice}.{nn.strip()}", https)
            for nn in namenodes.split(",")
        ]
    else:
        addresses = [_namenode_address(hdfs, "", https)]
    return [f"{scheme}://{address}" for address in addresses]


def livy_kerberos_auth_type():
    """Auth class for LivyOperator ``livy_conn_auth_type`` (HttpHook calls ``auth_type()``)."""
    from requests_kerberos import HTTPKerberosAuth, OPTIONAL

    class _LivyKerberosAuth(HTTPKerberosAuth):
        def __init__(self) -> None:
            super().__init__(mutual_authentication=OPTIONAL)

    return _LivyKerberosAuth


def kerberos_hdfs_client():
    """WebHDFS client using the task pod Kerberos ticket and BCC truststore."""
    import requests
    from hdfs.ext.kerberos import KerberosClient

    session = requests.Session()
    session.trust_env = False
    if TRUSTSTORE_PEM.is_file():
        session.verify = str(TRUSTSTORE_PEM)
    return KerberosClient(
        ";".join(webhdfs_urls()),
        mutual_auth="OPTIONAL",
        session=session,
    )


def hdfs_uri_for(path: str) -> str:
    """Build ``hdfs://…`` URI for a cluster-relative path."""
    core = site_props(HADOOP_CONF / "core-site.xml")
    base = core["fs.defaultFS"].rstrip("/")
    rel = path if path.startswith("/") else f"/{path}"
    return f"{base}{rel}"
