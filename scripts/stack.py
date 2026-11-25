"""Shared helpers for the demo scripts: read .env and run commands inside the compose services.

Standard library only, so the scripts run with a plain Python 3 install on Windows, macOS or Linux.
"""
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
GROUP_ID = "order-consumers"


def load_env():
    env = {}
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip()
    return env


ENV = load_env()
ITEM_ID = ENV["ITEM_ID"]
STOCK = int(ENV["STOCK"])


def compose(*args):
    """Run `docker compose <args>` in the project folder and return its stdout."""
    result = subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace",
    )
    if result.returncode != 0:
        sys.exit(f"docker compose {' '.join(args)} failed:\n{result.stderr.strip()}")
    return result.stdout


def redis(*args):
    return compose("exec", "-T", "redis", "redis-cli", *args).strip()


def sql(query):
    return compose(
        "exec", "-T", "postgres", "psql", "-U", ENV["POSTGRES_USER"], "-d", ENV["POSTGRES_DB"], "-tAc", query
    ).strip()


def consumer_lag():
    """Total messages in the orders topic not yet committed by the consumer group (None if the group is unknown)."""
    out = compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", "localhost:9092", "--describe", "--group", GROUP_ID,
    )
    lines = [line.split() for line in out.splitlines() if line.strip()]
    header = next((cols for cols in lines if "LAG" in cols and "LOG-END-OFFSET" in cols), None)
    if header is None:
        return None
    i_lag, i_end = header.index("LAG"), header.index("LOG-END-OFFSET")
    total = 0
    for cols in lines[lines.index(header) + 1:]:
        if len(cols) <= max(i_lag, i_end):
            continue
        lag, end = cols[i_lag], cols[i_end]
        if lag.isdigit():
            total += int(lag)
        elif end.isdigit():  # no committed offset yet: everything in the partition is unconsumed
            total += int(end)
    return total


def wait_for_drain(timeout=60):
    """Block until the consumers have written every order in Kafka to Postgres."""
    deadline = time.monotonic() + timeout
    while True:
        lag = consumer_lag()
        if lag in (0, None):
            return True
        if time.monotonic() > deadline:
            print(f"  still {lag} orders waiting in Kafka after {timeout}s")
            return False
        print(f"  {lag} orders still waiting in Kafka...")
        time.sleep(1)
