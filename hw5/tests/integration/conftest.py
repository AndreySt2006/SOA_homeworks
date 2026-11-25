from __future__ import annotations

import os
import time
from typing import Any, Callable

import clickhouse_connect
import httpx
import pytest

PRODUCER_URL = os.environ.get("PRODUCER_URL", "http://localhost:8000")
AGGREGATOR_URL = os.environ.get("AGGREGATOR_URL", "http://localhost:8001")


def wait_for(fn: Callable[[], Any], timeout: float = 90, interval: float = 1.0, what: str = "condition") -> Any:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {what}; last value: {last!r}")


@pytest.fixture(scope="session")
def producer() -> httpx.Client:
    with httpx.Client(base_url=PRODUCER_URL, timeout=30) as client:
        wait_for(lambda: client.get("/health").status_code == 200, what="producer health")
        yield client


@pytest.fixture(scope="session")
def aggregator() -> httpx.Client:
    with httpx.Client(base_url=AGGREGATOR_URL, timeout=120) as client:
        wait_for(lambda: client.get("/health").status_code == 200, what="aggregator health")
        yield client


@pytest.fixture(scope="session")
def ch():
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        username=os.environ.get("CLICKHOUSE_USER", "analytics"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", "analytics"),
        database="analytics",
    )
