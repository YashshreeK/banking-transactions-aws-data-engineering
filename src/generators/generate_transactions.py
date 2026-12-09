
import csv
import json
import random
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

SEED = 42
NUM_EVENTS = 10_000

ROOT = Path(__file__).resolve().parents[2]
REFERENCE_DIR = ROOT / "data" / "reference"
OUTPUT_FILE = ROOT / "data" / "sample_events" / "transactions.jsonl"

rng = random.Random(SEED)


def read_csv(filename):
    with open(REFERENCE_DIR / filename, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def amount_string(value):
    return str(Decimal(str(value)).quantize(Decimal("0.01")))


def make_event(transaction_id, event_id, account, transaction_type,
               timestamp, status, merchants, active_accounts):
    merchant_id = None
    destination_id = None

    if transaction_type in ("CARD_PAYMENT", "REFUND"):
        merchant_id = rng.choice(merchants)["merchant_id"]

    if transaction_type == "TRANSFER":
        destinations = [
            a for a in active_accounts
            if a["account_id"] != account["account_id"]
        ]
        destination_id = rng.choice(destinations)["account_id"]

    amount = amount_string(rng.randint(5, 5000) + rng.randint(0, 99) / 100)

    return {
        "event_id": event_id,
        "transaction_id": transaction_id,
        "customer_id": account["customer_id"],
        "account_id": account["account_id"],
        "destination_account_id": destination_id,
        "merchant_id": merchant_id,
        "transaction_type": transaction_type,
        "amount": amount,
        "currency": "USD",
        "transaction_timestamp": timestamp.isoformat().replace("+00:00", "Z"),
        "channel": rng.choice(["MOBILE", "WEB", "ATM", "POS"]),
        "country": "US",
        "status": status
    }


def main():
    customers = read_csv("customers.csv")
    accounts = read_csv("accounts.csv")
    merchants = read_csv("merchants.csv")

    customer_ids = {c["customer_id"] for c in customers}
    active_accounts = [a for a in accounts if a["status"] == "ACTIVE"]

    assert active_accounts, "No active accounts found"
    assert all(a["customer_id"] in customer_ids for a in active_accounts)
    assert merchants, "No merchants found"

    events = []
    next_transaction = 1
    next_event = 1

    start_time = datetime(2026, 10, 1, tzinfo=timezone.utc)
    transaction_types = [
        "DEPOSIT", "WITHDRAWAL", "TRANSFER",
        "CARD_PAYMENT", "REFUND"
    ]

    # Generate 9,700 unique transactions.
    for i in range(9700):
        account = rng.choice(active_accounts)
        transaction_type = rng.choice(transaction_types)
        timestamp = start_time + timedelta(seconds=i * 10)

        event = make_event(
            f"txn-{next_transaction:06d}",
            f"evt-{next_event:06d}",
            account,
            transaction_type,
            timestamp,
            "COMPLETED",
            merchants,
            active_accounts
        )
        events.append(event)
        next_transaction += 1
        next_event += 1

    # Add 100 legitimate lifecycle events for existing transactions.
    # These have new event IDs but reuse transaction IDs.
    for original in events[:100]:
        updated = original.copy()
        updated["event_id"] = f"evt-{next_event:06d}"
        updated["status"] = "REVERSED"
        original_time = datetime.fromisoformat(
            original["transaction_timestamp"].replace("Z", "+00:00")
        )
        updated["transaction_timestamp"] = (
            original_time + timedelta(minutes=5)
        ).isoformat().replace("+00:00", "Z")
        events.append(updated)
        next_event += 1

    # Add 100 duplicate deliveries (same event ID and payload).
    duplicates = [event.copy() for event in events[100:200]]
    events.extend(duplicates)

    # Add 50 suspicious high-value transactions.
    for i in range(50):
        account = rng.choice(active_accounts)
        event = make_event(
            f"txn-{next_transaction:06d}",
            f"evt-{next_event:06d}",
            account,
            "TRANSFER",
            start_time + timedelta(days=2, seconds=i),
            "COMPLETED",
            merchants,
            active_accounts
        )
        event["amount"] = amount_string(rng.randint(15000, 50000))
        events.append(event)
        next_transaction += 1
        next_event += 1

    # Add 50 deliberately invalid events.
    for i in range(50):
        account = rng.choice(active_accounts)
        event = make_event(
            f"txn-{next_transaction:06d}",
            f"evt-{next_event:06d}",
            account,
            "WITHDRAWAL",
            start_time + timedelta(days=3, seconds=i),
            "COMPLETED",
            merchants,
            active_accounts
        )
        event["amount"] = "-100.00" if i % 2 == 0 else "0.00"
        events.append(event)
        next_transaction += 1
        next_event += 1

    # Shuffle delivery order to simulate out-of-order arrival.
    rng.shuffle(events)

    assert len(events) == NUM_EVENTS
    assert len({e["event_id"] for e in events}) == 9900

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        for event in events:
            f.write(json.dumps(event) + "\n")

    print(f"Generated {len(events):,} transaction events")
    print(f"Unique event IDs: {len(set(e['event_id'] for e in events)):,}")
    print(f"Unique transaction IDs: {len(set(e['transaction_id'] for e in events)):,}")
    print(f"Output: {OUTPUT_FILE}")
    print("Transaction types:", dict(Counter(
        e["transaction_type"] for e in events
    )))
    print("Generation completed successfully!")


if __name__ == "__main__":
    main()
