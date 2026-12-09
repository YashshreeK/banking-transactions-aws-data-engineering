import json
from collections import Counter

event_ids = Counter()
transaction_ids = Counter()

with open("data/sample_events/transactions.jsonl") as f:
    for line in f:
        record = json.loads(line)
        event_ids[record["event_id"]] += 1
        transaction_ids[record["transaction_id"]] += 1

duplicate_events = sum(count - 1 for count in event_ids.values() if count > 1)

repeated_transaction_ids = sum(
    count - 1 for count in transaction_ids.values() if count > 1
)

print("Total records:", sum(event_ids.values()))
print("Unique event IDs:", len(event_ids))
print("Duplicate event records:", duplicate_events)
print("Unique transaction IDs:", len(transaction_ids))
print("Repeated transaction ID records:", repeated_transaction_ids)