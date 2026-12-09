
import json
from decimal import Decimal, InvalidOperation
from pathlib import Path


# Fraud detection configuration
HIGH_VALUE_THRESHOLD = Decimal("10000")

FRAUD_RULES = {
    "FRAUD_001": "High-value transfer exceeding $10,000",
    "FRAUD_002": "Invalid transaction amount (zero or negative)",
}


def detect_fraud(transaction):
    """
    Evaluate stateless fraud rules for a banking transaction.

    Returns a result containing triggered rules and risk status.
    """

    triggered_rules = []

    try:
        amount = Decimal(str(transaction["amount"]))
    except (KeyError, InvalidOperation, ValueError, TypeError):
        triggered_rules.append("FRAUD_002")
        amount = None

    if amount is not None:
        if not amount.is_finite() or amount <= 0:
            triggered_rules.append("FRAUD_002")

        if (
            amount.is_finite()
            and transaction.get("transaction_type") == "TRANSFER"
            and amount > HIGH_VALUE_THRESHOLD
        ):
            triggered_rules.append("FRAUD_001")

    return {
        "event_id": transaction.get("event_id"),
        "transaction_id": transaction.get("transaction_id"),
        "account_id": transaction.get("account_id"),
        "amount": str(transaction.get("amount")),
        "transaction_type": transaction.get("transaction_type"),
        "is_suspicious": bool(triggered_rules),
        "triggered_rules": triggered_rules,
        "risk_status": "FLAGGED" if triggered_rules else "CLEAR",
    }


def test_fraud_detector():
    """Test fraud detection against locally generated transactions."""

    project_root = Path(__file__).resolve().parents[2]
    file_path = (
        project_root / "data" / "sample_events" / "transactions.jsonl"
    )

    total_events = 0
    flagged_events = 0
    rule_counts = {rule: 0 for rule in FRAUD_RULES}

    with open(file_path, "r", encoding="utf-8") as file:
        for line in file:
            if not line.strip():
                continue

            transaction = json.loads(line)
            result = detect_fraud(transaction)

            total_events += 1

            if result["is_suspicious"]:
                flagged_events += 1

                if flagged_events <= 5:
                    print(json.dumps(result, indent=2))

            for rule in result["triggered_rules"]:
                rule_counts[rule] += 1

    print("\n========== FRAUD DETECTION SUMMARY ==========")
    print(f"Total events evaluated: {total_events}")
    print(f"Suspicious events: {flagged_events}")

    for rule, count in rule_counts.items():
        print(f"{rule} ({FRAUD_RULES[rule]}): {count}")


if __name__ == "__main__":
    test_fraud_detector()
