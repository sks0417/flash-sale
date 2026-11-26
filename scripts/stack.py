"""Shared helpers for the demo scripts: read .env, run commands inside Redis, Postgres and Kafka, run k6.

FLASH_SALE_TARGET picks where the stack runs: "compose" (default, docker compose) or "k8s"
(the flash-sale namespace on the current kubectl context, deployed from k8s/).

Standard library only, so the scripts run with a plain Python 3 install on Windows, macOS or Linux.
"""
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
GROUP_ID = "order-consumers"
TARGET = os.environ.get("FLASH_SALE_TARGET", "compose")
if TARGET not in ("compose", "k8s"):
    sys.exit(f"FLASH_SALE_TARGET must be compose or k8s, not {TARGET!r}")

NAMESPACE = "flash-sale"
# Where each service runs on Kubernetes (names from k8s/; Strimzi names the broker pod <cluster>-<pool>-<id>)
K8S_EXEC_TARGETS = {"redis": "deploy/redis", "postgres": "deploy/postgres", "kafka": "pod/flash-sale-dual-role-0"}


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
STOCK = int(ENV["K8S_STOCK" if TARGET == "k8s" else "STOCK"])


def run(*cmd):
    """Run a command in the project folder and return its stdout; exit with its stderr if it fails."""
    result = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if result.returncode != 0:
        sys.exit(f"{' '.join(cmd)} failed:\n{result.stderr.strip()}")
    return result.stdout


def kubectl(*args):
    return run("kubectl", "-n", NAMESPACE, *args)


def exec_in(service, *cmd):
    """Run a command inside the redis, postgres or kafka container and return its stdout."""
    if TARGET == "k8s":
        return kubectl("exec", K8S_EXEC_TARGETS[service], "--", *cmd)
    return run("docker", "compose", "exec", "-T", service, *cmd)


def redis(*args):
    return exec_in("redis", "redis-cli", *args).strip()


def sql(query):
    return exec_in("postgres", "psql", "-U", ENV["POSTGRES_USER"], "-d", ENV["POSTGRES_DB"], "-tAc", query).strip()


def consumer_lag():
    """Total messages in the orders topic not yet committed by the consumer group (None if the group is unknown)."""
    out = exec_in(
        "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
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


def run_k6():
    """Run loadtest/flash-sale.js to the end with its output on the console; True if k6 passed."""
    if TARGET == "compose":
        return subprocess.run(["docker", "compose", "run", "--rm", "k6"], cwd=ROOT).returncode == 0

    # A Job runs once: replace the previous run's Job, then follow its pod's output
    kubectl("delete", "job", "k6", "--ignore-not-found", "--wait=true")
    kubectl("create", "-f", str(ROOT / "k8s" / "k6-job.yaml"))
    subprocess.run(["kubectl", "-n", NAMESPACE, "logs", "-f", "job/k6", "--pod-running-timeout=5m"], cwd=ROOT)
    while True:  # the log stream ends when k6 exits; the Job status follows shortly after
        succeeded, failed = kubectl("get", "job", "k6", "-o", "jsonpath={.status.succeeded} {.status.failed}").split(" ")
        if succeeded or failed:
            return succeeded == "1"
        time.sleep(1)
