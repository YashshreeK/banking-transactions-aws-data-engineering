import json
from collections import Counter

file_path = "data/sample_events/transactions.jsonl"

transaction_types = Counter()
statuses = Counter()
null_destinations = Counter()
null_merchants = Counter()

with open(file_path, "r") as f:
    for line in f:
        record = json.loads(line)

        txn_type = record["transaction_type"]

        transaction_types[txn_type] += 1
        statuses[record["status"]] += 1

        if record["destination_account_id"] is None:
            null_destinations[txn_type] += 1

        if record["merchant_id"] is None:
            null_merchants[txn_type] += 1

print("Transaction Types:", dict(transaction_types))
print("Statuses:", dict(statuses))
print("Null Destination Accounts:", dict(null_destinations))
print("Null Merchants:", dict(null_merchants))