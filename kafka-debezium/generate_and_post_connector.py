"""
Registers (or updates) the Debezium Postgres connector via the Kafka Connect REST API.

Run from your host machine after `docker compose up -d`:
    generate_and_post_connector.py

Notes:
  * The connector runs INSIDE the Connect container, so it must reach Postgres by the
    Docker service name and internal port (postgres:5432), not localhost:5434.
  * POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_DB are read from .env.
    DEBEZIUM_DB_HOST and DEBEZIUM_DB_PORT are optional overrides.
"""
import json
import os
import sys
import time

import requests
from dotenv import load_dotenv

load_dotenv()

# -----------------------------
# Configuration
# -----------------------------
CONNECT_URL = os.getenv("CONNECT_URL", "http://localhost:8083")
CONNECTOR_NAME = "postgres-connector"

# "double" keeps numbers easy to use downstream; switch to "string" for exact decimal values
DECIMAL_MODE = "double"

WAIT_SECONDS = 120  # how long to wait for Kafka Connect to come up

# -----------------------------
# Env validation
# -----------------------------
required = ["POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"]
missing = [k for k in required if not os.getenv(k)]
if missing:
    sys.exit(
        f"Missing environment variables: {', '.join(missing)}. Check your .env file.")

# -----------------------------
# Connector config (the part under "config")
# -----------------------------
config = {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    # Container-to-container address, NOT the host-mapped port
    "database.hostname": os.getenv("DEBEZIUM_DB_HOST", "postgres"),
    "database.port": os.getenv("DEBEZIUM_DB_PORT", "5432"),
    "database.user": os.getenv("POSTGRES_USER"),
    "database.password": os.getenv("POSTGRES_PASSWORD"),
    "database.dbname": os.getenv("POSTGRES_DB"),
    "topic.prefix": "banking_server",
    "table.include.list": "public.customers,public.accounts,public.transactions",
    "plugin.name": "pgoutput",
    "slot.name": "banking_slot",
    "publication.autocreate.mode": "filtered",
    "tombstones.on.delete": "false",
    "decimal.handling.mode": DECIMAL_MODE,
}


# -----------------------------
# Helpers
# -----------------------------
def wait_for_connect() -> None:
    print(f"Waiting for Kafka Connect at {CONNECT_URL} ...")
    deadline = time.time() + WAIT_SECONDS
    while time.time() < deadline:
        try:
            if requests.get(f"{CONNECT_URL}/connectors", timeout=5).status_code == 200:
                print("Kafka Connect is ready.")
                return
        except requests.exceptions.RequestException:
            pass
        time.sleep(3)
    sys.exit(
        f"Kafka Connect did not respond within {WAIT_SECONDS}s. "
        "Check with: docker compose ps  and  docker logs <connect container>"
    )


def register() -> None:
    # PUT on /config creates the connector if missing and updates it if it exists,
    # so rerunning the script after editing the config applies the changes.
    url = f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/config"
    try:
        response = requests.put(
            url,
            headers={"Content-Type": "application/json"},
            data=json.dumps(config),
            timeout=15,
        )
    except requests.exceptions.RequestException as e:
        sys.exit(f"Request to Kafka Connect failed: {e}")

    if response.status_code == 201:
        print("Connector created successfully.")
    elif response.status_code == 200:
        print("Connector already existed; config updated.")
    else:
        sys.exit(
            f"Failed to register connector ({response.status_code}): {response.text}")


def show_status() -> None:
    time.sleep(3)  # give the task a moment to start
    try:
        r = requests.get(
            f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status", timeout=10)
        status = r.json()
    except (requests.exceptions.RequestException, ValueError) as e:
        print(f"Could not read connector status: {e}")
        return

    print(f"Connector state: {status['connector']['state']}")
    for task in status.get("tasks", []):
        print(f"Task {task['id']} state: {task['state']}")
        if task["state"] == "FAILED":
            print(task.get("trace", "")[:1500])


if __name__ == "__main__":
    wait_for_connect()
    register()
    show_status()
