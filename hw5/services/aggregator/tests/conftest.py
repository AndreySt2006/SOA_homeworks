"""Docker-less fixtures: chdb runs the real ClickHouse migrations, a throw-away local PostgreSQL, moto as S3."""

import glob
import os
import shutil
import socket
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path += [str(ROOT / "services" / "bootstrap"), str(Path(__file__).parent)]


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def ch_client(tmp_path_factory):
    pytest.importorskip("chdb")
    from bootstrap import split_sql
    from chdb_client import ChdbClient

    client = ChdbClient(str(tmp_path_factory.mktemp("chdb")))
    client.command("CREATE DATABASE analytics")
    for path in sorted((ROOT / "migrations" / "clickhouse").glob("*.sql")):
        for stmt in split_sql(path.read_text(), {}):
            if "movie_events_queue" not in stmt:  # chdb has no Kafka engine
                client.command(stmt)
    return client


@pytest.fixture(scope="session")
def pg_dsn():
    if os.environ.get("TEST_POSTGRES_DSN"):
        yield os.environ["TEST_POSTGRES_DSN"]
        return
    bins = sorted(glob.glob("/usr/lib/postgresql/*/bin"))
    if not bins:
        pytest.skip("no PostgreSQL available, set TEST_POSTGRES_DSN")
    data, port = tempfile.mkdtemp(), free_port()
    shutil.chown(data, "postgres")
    pg = lambda *cmd: subprocess.run(["runuser", "-u", "postgres", "--", *cmd], check=True, capture_output=True)  # noqa: E731
    pg(f"{bins[-1]}/initdb", "-D", data, "-A", "trust", "-U", "postgres")
    pg(f"{bins[-1]}/pg_ctl", "-D", data, "-l", f"{data}/log", "-o", f"-p {port} -k /tmp", "-w", "start")
    yield f"postgresql://postgres@127.0.0.1:{port}/postgres"
    pg(f"{bins[-1]}/pg_ctl", "-D", data, "-m", "immediate", "stop")


@pytest.fixture(scope="session")
def migrated_pg(pg_dsn):
    import bootstrap

    bootstrap.PG_DSN, bootstrap.MIGRATIONS_DIR = pg_dsn, ROOT / "migrations"
    bootstrap.migrate_postgres()
    bootstrap.migrate_postgres()
    return pg_dsn


@pytest.fixture(scope="session")
def s3_endpoint():
    from moto.server import ThreadedMotoServer
    port = free_port()
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=port, verbose=False)
    server.start()
    yield f"http://127.0.0.1:{port}"
    server.stop()
