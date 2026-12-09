
import argparse
import json
import time
from pathlib import Path

import boto3
from botocore.exceptions import BotoCoreError, ClientError


# AWS configuration
AWS_REGION = "us-east-2"
STREAM_NAME = "banking-transactions-dev"

# Resolve the transaction file relative to the project
PROJECT_ROOT = Path(__file__).resolve().parents[2]
TRANSACTIONS_FILE = (
    PROJECT_ROOT / "data" / "sample_events" / "transactions.jsonl"
)


def stream_transactions(limit=10, delay=0.1):
    """Read synthetic transactions and publish them to Kinesis."""

    kinesis = boto3.client("kinesis", region_name=AWS_REGION)

    if not TRANSACTIONS_FILE.exists():
        raise FileNotFoundError(
            f"Transaction file not found: {TRANSACTIONS_FILE}"
        )

    sent_count = 0

    with open(TRANSACTIONS_FILE, "r", encoding="utf-8") as file:
        for line in file:
            if sent_count >= limit:
                break

            if not line.strip():
                continue

            transaction = json.loads(line)

            # Keep events for the same account in the same shard.
            partition_key = str(transaction["account_id"])

            response = kinesis.put_record(
                StreamName=STREAM_NAME,
                Data=json.dumps(transaction).encode("utf-8"),
                PartitionKey=partition_key,
            )

            sent_count += 1

            print(
                f"Sent {sent_count}/{limit} | "
                f"Transaction: {transaction['transaction_id']} | "
                f"Shard: {response['ShardId']}"
            )

            time.sleep(delay)

    print(f"\nSuccessfully sent {sent_count} transactions to Kinesis.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Stream synthetic banking transactions to Kinesis"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=10,
        help="Maximum number of events to send (default: 10)",
    )

    parser.add_argument(
        "--delay",
        type=float,
        default=0.1,
        help="Delay in seconds between records (default: 0.1)",
    )

    args = parser.parse_args()

    try:
        if args.limit < 1 or args.delay < 0:
            parser.error("--limit must be positive and --delay nonnegative")

        stream_transactions(limit=args.limit, delay=args.delay)

    except (ClientError, BotoCoreError, OSError, ValueError, KeyError) as error:
        print(f"Error publishing transactions: {error}")
        raise SystemExit(1)
