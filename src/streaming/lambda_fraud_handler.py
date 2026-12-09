
import base64
import binascii
import json
import logging

from fraud_detector import detect_fraud


# Lambda sends these logs to CloudWatch when deployed.
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def lambda_handler(event, context):
    """
    Process a batch of Kinesis banking transaction records.

    Decode each record, evaluate fraud rules, and log results.

    Raise an exception if processing fails so Lambda can retry
    the batch rather than silently losing records.
    """

    records = event.get("Records", [])

    processed_count = 0
    flagged_count = 0
    rule_counts = {
        "FRAUD_001": 0,
        "FRAUD_002": 0,
    }

    logger.info("Received Kinesis batch with %d records", len(records))

    for record in records:
        try:
            # Kinesis event source mapping delivers Base64 data.
            encoded_data = record["kinesis"]["data"]

            decoded_data = base64.b64decode(
                encoded_data, validate=True
            ).decode("utf-8")

            transaction = json.loads(decoded_data)

            if not isinstance(transaction, dict):
                raise ValueError(
                    "Transaction payload must be a JSON object"
                )

            # Reuse the existing fraud detection engine.
            result = detect_fraud(transaction)

            processed_count += 1

            if result["is_suspicious"]:
                flagged_count += 1

                logger.warning(
                    "FRAUD_ALERT %s",
                    json.dumps(result)
                )

            for rule in result["triggered_rules"]:
                rule_counts[rule] += 1

        except (
            KeyError,
            TypeError,
            ValueError,
            UnicodeDecodeError,
            binascii.Error,
        ):
            logger.exception(
                "Failed to process Kinesis record: eventID=%s",
                record.get("eventID") if isinstance(record, dict) else None,
            )

            # Let the Lambda event source mapping retry.
            raise

    summary = {
        "status": "SUCCESS",
        "records_received": len(records),
        "records_processed": processed_count,
        "suspicious_events": flagged_count,
        "rule_counts": rule_counts,
    }

    logger.info("FRAUD_BATCH_SUMMARY %s", json.dumps(summary))

    return summary
