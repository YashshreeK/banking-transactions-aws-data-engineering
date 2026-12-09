import json
from decimal import Decimal, InvalidOperation
from collections import Counter

invalid_amounts = Counter()
invalid_examples = []

with open("data/sample_events/transactions.jsonl") as f:
    for line in f:
        record = json.loads(line)

        try:
            amount = Decimal(str(record["amount"]))

            if not amount.is_finite() or amount <= 0:
                invalid_amounts[record["transaction_type"]] += 1
                if len(invalid_examples) < 5:
                    invalid_examples.append({
                        "transaction_id": record["transaction_id"],
                        "transaction_type": record["transaction_type"],
                        "amount": record["amount"]
                    })

        except (InvalidOperation, ValueError, TypeError):
            invalid_amounts[record["transaction_type"]] += 1

print("Invalid amounts by transaction type:", dict(invalid_amounts))
print("Total invalid amount records:", sum(invalid_amounts.values()))
print("Examples:", invalid_examples)