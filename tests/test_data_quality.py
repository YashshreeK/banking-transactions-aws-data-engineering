
from pathlib import Path
import subprocess
import sys
import json
import csv
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[1]

PIPELINE_SCRIPT = (
    PROJECT_ROOT / "src/silver/transform_bronze_to_silver_test.py"
)

TEST_BRONZE = (
    PROJECT_ROOT / "data/test/bronze/transactions.jsonl"
)

CUSTOMERS_FILE = PROJECT_ROOT / "data/reference/customers.csv"
ACCOUNTS_FILE = PROJECT_ROOT / "data/test/accounts.csv"


def run_pipeline():
    result = subprocess.run(
        [sys.executable, str(PIPELINE_SCRIPT)],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True
    )

    if result.returncode != 0:
        print(result.stdout)
        print(result.stderr)
        raise RuntimeError("Spark pipeline execution failed")

    return result.stdout


def validate_dq_result(expected_code, expected_event_id):
    """Validate the actual Spark output for one negative test."""

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("AutomatedDQTests")
        .getOrCreate()
    )

    try:
        quarantine_path = str(
            PROJECT_ROOT / "data/test/quarantine/transactions"
        )

        silver_path = str(
            PROJECT_ROOT / "data/test/silver/transactions"
        )

        quarantine_df = spark.read.parquet(quarantine_path)
        silver_df = spark.read.parquet(silver_path)

        rejected = quarantine_df.select(
            "event_id", "dq_error_code"
        ).collect()

        assert len(rejected) == 1, (
            f"Expected 1 quarantined record, got {len(rejected)}"
        )

        assert rejected[0]["event_id"] == expected_event_id, (
            f"Expected event_id={expected_event_id!r}, "
            f"got {rejected[0]['event_id']!r}"
        )

        assert rejected[0]["dq_error_code"] == expected_code, (
            f"Expected {expected_code}, "
            f"got {rejected[0]['dq_error_code']}"
        )

        assert silver_df.count() == 0, (
            "Expected 0 Silver records"
        )

        print(f"{expected_code}: PASSED")
        print("  - Expected invalid transaction successfully quarantined")
        print(f"  - Quarantine error code verified: {expected_code}")
        print("  - Silver contains 0 records")
        print("  - Reconciliation passed")

    finally:
        spark.stop()


def test_dq001():
    """Verify missing event ID is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    valid_customer_ids = {
        c["customer_id"] for c in customers
    }

    # Choose a valid ACTIVE account and its actual owner
    source_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
        and a["customer_id"] in valid_customer_ids
    )

    txn = {
        "event_id": None,
        "transaction_id": "txn-auto-dq001-001",
        "customer_id": source_account["customer_id"],
        "account_id": source_account["account_id"],
        "transaction_type": "DEPOSIT",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": None
    }

    # Write transaction to isolated Bronze
    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    # Execute isolated Spark pipeline
    output = run_pipeline()

    assert "Reconciliation passed: True" in output

    # Validate actual Quarantine and Silver data
    validate_dq_result(
        expected_code="DQ_001",
        expected_event_id=None
    )


def test_dq002():
    """Verify missing mandatory transaction ID is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    valid_customer_ids = {
        c["customer_id"] for c in customers
    }

    # Select a valid ACTIVE account with a valid owner
    source_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
        and a["customer_id"] in valid_customer_ids
    )

    txn = {
        "event_id": "evt-auto-dq002-001",
        "transaction_id": None,
        "customer_id": source_account["customer_id"],
        "account_id": source_account["account_id"],
        "transaction_type": "DEPOSIT",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": None
    }

    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    output = run_pipeline()

    assert "Reconciliation passed: True" in output

    validate_dq_result(
        expected_code="DQ_002",
        expected_event_id="evt-auto-dq002-001"
    )


def test_dq003():
    """Verify invalid transaction type is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    valid_customer_ids = {
        c["customer_id"] for c in customers
    }

    # Select a valid ACTIVE account with a valid owner
    source_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
        and a["customer_id"] in valid_customer_ids
    )

    txn = {
        "event_id": "evt-auto-dq003-001",
        "transaction_id": "txn-auto-dq003-001",
        "customer_id": source_account["customer_id"],
        "account_id": source_account["account_id"],
        "transaction_type": "INVALID_TYPE",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": None
    }

    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    output = run_pipeline()

    assert "Reconciliation passed: True" in output

    validate_dq_result(
        expected_code="DQ_003",
        expected_event_id="evt-auto-dq003-001"
    )


def test_dq004():
    """Verify missing transaction timestamp is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    valid_customer_ids = {
        c["customer_id"] for c in customers
    }

    # Select a valid ACTIVE account with a valid owner
    source_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
        and a["customer_id"] in valid_customer_ids
    )

    txn = {
        "event_id": "evt-auto-dq004-001",
        "transaction_id": "txn-auto-dq004-001",
        "customer_id": source_account["customer_id"],
        "account_id": source_account["account_id"],
        "transaction_type": "DEPOSIT",
        "status": "COMPLETED",
        "transaction_timestamp": None,
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": None
    }

    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    output = run_pipeline()

    assert "Reconciliation passed: True" in output

    validate_dq_result(
        expected_code="DQ_004",
        expected_event_id="evt-auto-dq004-001"
    )


def test_dq005():
    """Verify negative transaction amount is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    valid_customer_ids = {
        c["customer_id"] for c in customers
    }

    # Select a valid ACTIVE account with a valid owner
    source_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
        and a["customer_id"] in valid_customer_ids
    )

    txn = {
        "event_id": "evt-auto-dq005-001",
        "transaction_id": "txn-auto-dq005-001",
        "customer_id": source_account["customer_id"],
        "account_id": source_account["account_id"],
        "transaction_type": "DEPOSIT",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "-100.00",
        "destination_account_id": None,
        "merchant_id": None
    }

    # Write isolated Bronze test data
    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    # Execute isolated pipeline
    output = run_pipeline()

    assert "Reconciliation passed: True" in output

    # Validate actual Parquet results
    validate_dq_result(
        expected_code="DQ_005",
        expected_event_id="evt-auto-dq005-001"
    )


def test_dq006():
    """Verify TRANSFER without destination account is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    valid_customer_ids = {
        c["customer_id"] for c in customers
    }

    # Select a valid ACTIVE source account with a valid owner
    source_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
        and a["customer_id"] in valid_customer_ids
    )

    txn = {
        "event_id": "evt-auto-dq006-001",
        "transaction_id": "txn-auto-dq006-001",
        "customer_id": source_account["customer_id"],
        "account_id": source_account["account_id"],
        "transaction_type": "TRANSFER",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": None
    }

    # Write isolated Bronze test data
    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    # Execute isolated Spark pipeline
    output = run_pipeline()

    assert "Reconciliation passed: True" in output

    # Validate actual Quarantine and Silver Parquet
    validate_dq_result(
        expected_code="DQ_006",
        expected_event_id="evt-auto-dq006-001"
    )


def test_dq007():
    """Verify CARD_PAYMENT without merchant ID is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    valid_customer_ids = {
        c["customer_id"] for c in customers
    }

    # Select a valid ACTIVE source account with a valid owner
    source_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
        and a["customer_id"] in valid_customer_ids
    )

    txn = {
        "event_id": "evt-auto-dq007-001",
        "transaction_id": "txn-auto-dq007-001",
        "customer_id": source_account["customer_id"],
        "account_id": source_account["account_id"],
        "transaction_type": "CARD_PAYMENT",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": None
    }

    # Write isolated Bronze test data
    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    # Execute isolated Spark pipeline
    output = run_pipeline()

    assert "Reconciliation passed: True" in output

    # Validate actual Quarantine and Silver Parquet
    validate_dq_result(
        expected_code="DQ_007",
        expected_event_id="evt-auto-dq007-001"
    )

def test_dq008():
    """Verify nonexistent customer is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    # Select a valid ACTIVE source account
    source_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
    )

    # Use a customer ID that does not exist in Customer Master
    invalid_customer = "cust-test-nonexistent"

    assert invalid_customer not in {
        c["customer_id"] for c in customers
    }

    txn = {
        "event_id": "evt-auto-dq008-001",
        "transaction_id": "txn-auto-dq008-001",
        "customer_id": invalid_customer,
        "account_id": source_account["account_id"],
        "transaction_type": "DEPOSIT",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": None
    }

    # Write test transaction to isolated Bronze
    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    # Execute isolated Spark pipeline
    output = run_pipeline()

    assert "Reconciliation passed: True" in output

    # Validate actual Quarantine and Silver Parquet data
    validate_dq_result(
        expected_code="DQ_008",
        expected_event_id="evt-auto-dq008-001"
    )



def test_dq009():
    """Verify nonexistent source account is quarantined."""

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    # Use a valid customer to pass DQ_008
    valid_customer = customers[0]["customer_id"]

    # Use a nonexistent account to trigger DQ_009
    invalid_account = "acc-test-nonexistent"

    assert invalid_account not in {
        a["account_id"] for a in accounts
    }

    txn = {
        "event_id": "evt-auto-dq009-001",
        "transaction_id": "txn-auto-dq009-001",
        "customer_id": valid_customer,
        "account_id": invalid_account,
        "transaction_type": "DEPOSIT",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": None
    }

    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    output = run_pipeline()
    assert "Reconciliation passed: True" in output

    validate_dq_result(
        expected_code="DQ_009",
        expected_event_id="evt-auto-dq009-001"
    )



def test_dq010():
    """Verify account ownership mismatch is quarantined."""

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    # Choose an existing ACTIVE account
    account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
    )

    # Choose a valid customer who does NOT own the account
    wrong_customer = next(
        c["customer_id"]
        for c in customers
        if c["customer_id"] != account["customer_id"]
    )

    txn = {
        "event_id": "evt-auto-dq010-001",
        "transaction_id": "txn-auto-dq010-001",
        "customer_id": wrong_customer,
        "account_id": account["account_id"],
        "transaction_type": "DEPOSIT",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": None
    }

    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    output = run_pipeline()
    assert "Reconciliation passed: True" in output

    validate_dq_result(
        expected_code="DQ_010",
        expected_event_id="evt-auto-dq010-001"
    )


def test_dq011():
    """Verify an inactive account is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    valid_customer_ids = {
        c["customer_id"] for c in customers
    }

    # Select the BLOCKED account from our test master
    blocked_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "BLOCKED"
        and a["customer_id"] in valid_customer_ids
    )

    txn = {
        "event_id": "evt-auto-dq011-001",
        "transaction_id": "txn-auto-dq011-001",
        "customer_id": blocked_account["customer_id"],
        "account_id": blocked_account["account_id"],
        "transaction_type": "DEPOSIT",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": None
    }

    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    output = run_pipeline()
    assert "Reconciliation passed: True" in output

    validate_dq_result(
        expected_code="DQ_011",
        expected_event_id="evt-auto-dq011-001"
    )
      


def test_dq012():
    """Verify invalid transfer destination is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    valid_customer_ids = {
        c["customer_id"] for c in customers
    }

    # Select a valid ACTIVE source account
    source_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
        and a["customer_id"] in valid_customer_ids
    )

    # Destination must not exist in Account Master
    invalid_destination = "acc-test-nonexistent"

    assert invalid_destination not in {
        a["account_id"] for a in accounts
    }

    txn = {
        "event_id": "evt-auto-dq012-001",
        "transaction_id": "txn-auto-dq012-001",
        "customer_id": source_account["customer_id"],
        "account_id": source_account["account_id"],
        "transaction_type": "TRANSFER",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": invalid_destination,
        "merchant_id": None
    }

    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    output = run_pipeline()
    assert "Reconciliation passed: True" in output

    validate_dq_result(
        expected_code="DQ_012",
        expected_event_id="evt-auto-dq012-001"
    )



def test_dq013():
    """Verify invalid merchant is quarantined."""

    with ACCOUNTS_FILE.open(newline="") as f:
        accounts = list(csv.DictReader(f))

    with CUSTOMERS_FILE.open(newline="") as f:
        customers = list(csv.DictReader(f))

    with (
        PROJECT_ROOT / "data/reference/merchants.csv"
    ).open(newline="") as f:
        merchants = list(csv.DictReader(f))

    valid_customer_ids = {
        c["customer_id"] for c in customers
    }

    # Select a valid, ACTIVE source account
    source_account = next(
        a for a in accounts
        if a["status"].strip().upper() == "ACTIVE"
        and a["customer_id"] in valid_customer_ids
    )

    # Merchant must not exist in Merchant Master
    invalid_merchant = "merch-test-nonexistent"

    assert invalid_merchant not in {
        m["merchant_id"] for m in merchants
    }

    txn = {
        "event_id": "evt-auto-dq013-001",
        "transaction_id": "txn-auto-dq013-001",
        "customer_id": source_account["customer_id"],
        "account_id": source_account["account_id"],
        "transaction_type": "CARD_PAYMENT",
        "status": "COMPLETED",
        "transaction_timestamp": "2026-10-01T04:38:50Z",
        "amount": "609.45",
        "destination_account_id": None,
        "merchant_id": invalid_merchant
    }

    TEST_BRONZE.write_text(json.dumps(txn) + "\n")

    output = run_pipeline()

    assert "Reconciliation passed: True" in output

    validate_dq_result(
        expected_code="DQ_013",
        expected_event_id="evt-auto-dq013-001"
    )


if __name__ == "__main__":
    print("Starting automated DQ tests...")

    test_dq001()
    test_dq002()
    test_dq003()
    test_dq004()
    test_dq005()
    test_dq006()
    test_dq007()
    test_dq008()
    test_dq009()
    test_dq010()
    test_dq011()
    test_dq012()
    test_dq013()

    print("All automated tests PASSED!")
