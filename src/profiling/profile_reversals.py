import json
from collections import defaultdict

events_by_transaction = defaultdict(list)

with open("data/sample_events/transactions.jsonl") as f:
    for line in f:
        record = json.loads(line)
        events_by_transaction[record["transaction_id"]].append(record)

reversal_count = 0
valid_reversal_pairs = 0

for transaction_id, events in events_by_transaction.items():
    reversals = [e for e in events if e["status"] == "REVERSED"]

    for reversal in reversals:
        reversal_count += 1

        has_original = any(
            e["status"] == "COMPLETED"
            and e["event_id"] != reversal["event_id"]
            for e in events
        )

        if has_original:
            valid_reversal_pairs += 1

print("Total reversal events:", reversal_count)
print("Reversals with matching completed events:", valid_reversal_pairs)
print("Reversals without matching completed events:",
      reversal_count - valid_reversal_pairs)