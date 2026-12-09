
import json
from collections import Counter
from decimal import Decimal, InvalidOperation

records = []

with open("data/sample_events/transactions.jsonl") as f:
    for line in f:
        records.append(json.loads(line))

event_counts = Counter(r["event_id"] for r in records)

invalid_records = []

for record in records:
    try:
        amount = Decimal(str(record["amount"]))
        invalid = not amount.is_finite() or amount <= 0
    except (InvalidOperation, ValueError, TypeError):
        invalid = True

    if invalid:
        invalid_records.append(record)

invalid_duplicate_records = sum(
    1 for r in invalid_records
    if event_counts[r["event_id"]] > 1
)

valid_event_ids = {
    r["event_id"]
    for r in records
    if r not in invalid_records
}

print("Total Bronze records:", len(records))
print("Invalid amount records:", len(invalid_records))
print("Invalid records with repeated event IDs:",
      invalid_duplicate_records)
print("Unique valid event IDs:", len(valid_event_ids))
