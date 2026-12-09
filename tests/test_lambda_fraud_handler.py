
import base64
import json
import sys
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
STREAMING_DIR = PROJECT_ROOT / "src" / "streaming"

sys.path.insert(0, str(STREAMING_DIR))

from lambda_fraud_handler import lambda_handler


def create_kinesis_event(limit=10):
    """Simulate the Kinesis event structure received by Lambda."""

    transactions_file = (
        PROJECT_ROOT / "data" / "sample_events" / "transactions.jsonl"
    )

    records = []

    with open(transactions_file, "r", encoding="utf-8") as file:
        for line in file:
            if len(records) >= limit:
                break

            if not line.strip():
                continue

            transaction = json.loads(line)

            encoded_data = base64.b64encode(
                json.dumps(transaction).encode("utf-8")
            ).decode("utf-8")

            records.append({
                "eventID": f"shardId-000000000000:{len(records) + 1}",
                "eventSource": "aws:kinesis",
                "kinesis": {
                    "data": encoded_data,
                    "partitionKey": transaction["account_id"],
                    "sequenceNumber": str(len(records) + 1),
                },
            })

    return {"Records": records}


if __name__ == "__main__":
    # Test with all 10,000 generated events.
    event = create_kinesis_event(limit=10000)

    result = lambda_handler(event, None)

    print("\n========== LAMBDA TEST SUMMARY ==========")
    print(json.dumps(result, indent=2))

    assert result["records_processed"] == 10000
    assert result["suspicious_events"] == 100
    assert result["rule_counts"]["FRAUD_001"] == 50
    assert result["rule_counts"]["FRAUD_002"] == 50

    print("\nAll local Lambda assertions passed!")
