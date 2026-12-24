"""
Fake banking data generator.

Each iteration:
  1. Inserts NUM_CUSTOMERS new customers, each with ACCOUNTS_PER_CUSTOMER accounts.
  2. Applies NUM_TRANSACTIONS transactions against a random pool of EXISTING accounts
     (old and new). Every transaction updates account balances in the same database
     transaction as the insert, so balances always reconcile with the transactions table.

Usage:
    python generate_data.py            # loop forever (Ctrl+C to stop)
    python generate_data.py --once     # one iteration, then exit
    python generate_data.py --sleep 5  # loop with a 5-second pause

Requires a .env with POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD.
When running on the host (not inside Docker), POSTGRES_HOST=localhost and POSTGRES_PORT.
"""
import argparse
import os
import random
import sys
import time
import uuid
from collections import Counter
from decimal import ROUND_DOWN, Decimal

import psycopg2
from dotenv import load_dotenv
from faker import Faker

load_dotenv()

# -----------------------------
# Configuration
# -----------------------------
NUM_CUSTOMERS = 10             # new customers per iteration
ACCOUNTS_PER_CUSTOMER = 2
NUM_TRANSACTIONS = 50          # transactions per iteration
CURRENCY = "USD"

INITIAL_BALANCE_MIN = Decimal("10.00")
INITIAL_BALANCE_MAX = Decimal("1000.00")
TXN_AMOUNT_MIN = Decimal("1.00")
TXN_AMOUNT_MAX = Decimal("1000.00")

ACCOUNT_POOL_SIZE = 500        # random existing accounts to pick transactions from
TXN_TYPES = ["DEPOSIT", "WITHDRAWAL", "TRANSFER"]
TXN_WEIGHTS = [40, 35, 25]

DEFAULT_SLEEP_SECONDS = 2

# -----------------------------
# CLI
# -----------------------------
parser = argparse.ArgumentParser(description="Run fake banking data generator")
parser.add_argument("--once", action="store_true",
                    help="Run a single iteration and exit")
parser.add_argument("--sleep", type=float, default=DEFAULT_SLEEP_SECONDS,
                    help=f"Seconds between iterations (default {DEFAULT_SLEEP_SECONDS})")
args = parser.parse_args()

# -----------------------------
# Env validation
# -----------------------------
REQUIRED_ENV = ["POSTGRES_HOST", "POSTGRES_PORT",
                "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"]
missing = [k for k in REQUIRED_ENV if not os.getenv(k)]
if missing:
    sys.exit(
        f"Missing environment variables: {', '.join(missing)}. Check your .env file.")

fake = Faker()


# -----------------------------
# Helpers
# -----------------------------
def random_money(min_val: Decimal, max_val: Decimal) -> Decimal:
    val = Decimal(str(random.uniform(float(min_val), float(max_val))))
    return val.quantize(Decimal("0.01"), rounding=ROUND_DOWN)


def create_customers_and_accounts(cur) -> tuple[int, int]:
    """Insert new customers and their accounts. Returns (customers, accounts) created."""
    customer_count = 0
    account_count = 0
    for _ in range(NUM_CUSTOMERS):
        first_name = fake.first_name()
        last_name = fake.last_name()
        # uuid suffix keeps emails unique across runs, not just within one run
        email = f"{first_name}.{last_name}.{uuid.uuid4().hex[:8]}@example.com".lower(
        )

        cur.execute(
            "INSERT INTO customers (first_name, last_name, email) VALUES (%s, %s, %s) RETURNING id",
            (first_name, last_name, email),
        )
        customer_id = cur.fetchone()[0]
        customer_count += 1

        for _ in range(ACCOUNTS_PER_CUSTOMER):
            cur.execute(
                "INSERT INTO accounts (customer_id, account_type, balance, currency) "
                "VALUES (%s, %s, %s, %s)",
                (
                    customer_id,
                    random.choice(["SAVINGS", "CHECKING"]),
                    random_money(INITIAL_BALANCE_MIN, INITIAL_BALANCE_MAX),
                    CURRENCY,
                ),
            )
            account_count += 1
    return customer_count, account_count


def load_account_pool(cur) -> list[int]:
    cur.execute("SELECT id FROM accounts ORDER BY random() LIMIT %s",
                (ACCOUNT_POOL_SIZE,))
    return [row[0] for row in cur.fetchall()]


def apply_transaction(cur, pool: list[int]) -> str:
    """Insert one transaction and update balances atomically. Returns the final txn type."""
    account_id = random.choice(pool)
    txn_type = random.choices(TXN_TYPES, weights=TXN_WEIGHTS, k=1)[0]

    related_id = None
    if txn_type == "TRANSFER":
        others = [a for a in pool if a != account_id]
        if others:
            related_id = random.choice(others)
        else:
            txn_type = "DEPOSIT"

    # Lock rows in id order to avoid deadlocks, and read current balances
    ids = sorted({account_id, related_id} - {None})
    cur.execute(
        "SELECT id, balance FROM accounts WHERE id = ANY(%s) ORDER BY id FOR UPDATE",
        (ids,),
    )
    balances = dict(cur.fetchall())
    balance = balances[account_id]

    amount = random_money(TXN_AMOUNT_MIN, TXN_AMOUNT_MAX)

    # Money leaving the account can't exceed the balance (balance >= 0 CHECK constraint)
    if txn_type in ("WITHDRAWAL", "TRANSFER"):
        if balance < TXN_AMOUNT_MIN:
            # account is nearly empty, top it up instead
            txn_type, related_id = "DEPOSIT", None
        else:
            amount = min(amount, balance)

    if txn_type == "DEPOSIT":
        cur.execute(
            "UPDATE accounts SET balance = balance + %s WHERE id = %s", (amount, account_id))
    elif txn_type == "WITHDRAWAL":
        cur.execute(
            "UPDATE accounts SET balance = balance - %s WHERE id = %s", (amount, account_id))
    else:  # TRANSFER
        cur.execute(
            "UPDATE accounts SET balance = balance - %s WHERE id = %s", (amount, account_id))
        cur.execute(
            "UPDATE accounts SET balance = balance + %s WHERE id = %s", (amount, related_id))

    cur.execute(
        "INSERT INTO transactions (account_id, txn_type, amount, related_account_id, status) "
        "VALUES (%s, %s, %s, %s, 'COMPLETED')",
        (account_id, txn_type, amount, related_id),
    )
    return txn_type


def run_iteration(conn) -> None:
    with conn.cursor() as cur:
        customers, accounts = create_customers_and_accounts(cur)
    conn.commit()

    with conn.cursor() as cur:
        pool = load_account_pool(cur)
    conn.commit()

    counts = Counter()
    failed = 0
    for _ in range(NUM_TRANSACTIONS):
        try:
            with conn.cursor() as cur:
                txn_type = apply_transaction(cur, pool)
            conn.commit()  # one commit per transaction, so CDC sees them as separate events
            counts[txn_type] += 1
        except psycopg2.Error as e:
            conn.rollback()
            failed += 1
            print(f"  transaction failed and was rolled back: {e}")

    summary = ", ".join(
        f"{k}={v}" for k, v in sorted(counts.items())) or "none"
    print(f"Generated {customers} customers, {accounts} accounts, "
          f"{sum(counts.values())} transactions ({summary}), {failed} failed.")


# -----------------------------
# Main
# -----------------------------
def main() -> None:
    try:
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST"),
            port=os.getenv("POSTGRES_PORT"),
            dbname=os.getenv("POSTGRES_DB"),
            user=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD"),
        )
    except psycopg2.OperationalError as e:
        sys.exit(f"Could not connect to Postgres: {e}")

    conn.autocommit = False
    print(
        f"Connected to {os.getenv('POSTGRES_HOST')}:{os.getenv('POSTGRES_PORT')}/{os.getenv('POSTGRES_DB')}")

    try:
        iteration = 0
        while True:
            iteration += 1
            print(f"\n--- Iteration {iteration} started ---")
            run_iteration(conn)
            print(f"--- Iteration {iteration} finished ---")
            if args.once:
                break
            time.sleep(args.sleep)
    except KeyboardInterrupt:
        print("\nInterrupted by user. Exiting gracefully...")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
