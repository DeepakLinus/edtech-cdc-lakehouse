"""Create or update the Debezium connector. Safe to run repeatedly."""
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

CONNECT_URL = "http://localhost:8083"
NAME = "edtech-postgres"
CONFIG = Path(__file__).resolve().parents[1] / "connectors" / f"{NAME}.json"


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        CONNECT_URL + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read() or b"{}")


def wait_for_connect(attempts=40):
    for _ in range(attempts):
        try:
            call("GET", "/connectors")
            return
        except OSError:
            time.sleep(3)
    sys.exit("Kafka Connect is not reachable. Check: docker compose logs connect")


def main():
    wait_for_connect()
    try:
        call("PUT", f"/connectors/{NAME}/config", json.loads(CONFIG.read_text()))
    except urllib.error.HTTPError as err:
        sys.exit(f"Connector rejected: {err.read().decode()}")

    for _ in range(20):
        time.sleep(2)
        try:
            status = call("GET", f"/connectors/{NAME}/status")
        except urllib.error.HTTPError:
            continue  # status is not available immediately after creation
        tasks = status["tasks"]
        if any(t["state"] == "FAILED" for t in tasks):
            sys.exit(json.dumps(status, indent=2))
        if tasks and all(t["state"] == "RUNNING" for t in tasks):
            print(f"{NAME}: RUNNING")
            return
    sys.exit("Connector did not reach RUNNING state in time")


if __name__ == "__main__":
    main()