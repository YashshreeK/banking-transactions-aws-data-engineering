
import os

BUCKET_NAME = os.getenv(
    "BANKING_S3_BUCKET",
    "your-banking-data-bucket"
)

AWS_REGION = os.getenv(
    "AWS_REGION",
    "us-east-2"
)


def get_config(mode="test"):

    if mode not in ("test", "streaming"):

        raise ValueError(
            f"Unsupported execution mode: {mode}"
        )

    if mode == "test":

        bronze_prefix = "bronze/incremental/"

        output_prefix = "test/"

        file_suffix = ".jsonl"

    else:

        bronze_prefix = "bronze/transactions/"

        output_prefix = ""

        file_suffix = ".json.gz"

    s3_base = f"s3://{BUCKET_NAME}"

    return {

        "mode": mode,

        "bucket": BUCKET_NAME,

        "region": AWS_REGION,

        "bronze_prefix": bronze_prefix,

        "file_suffix": file_suffix,

        "reference_path": f"{s3_base}/reference",

        "silver_path":
            f"{s3_base}/{output_prefix}silver/transactions",

        "quarantine_path":
            f"{s3_base}/{output_prefix}quarantine/transactions",

        "audit_path":
            f"{s3_base}/{output_prefix}audit/duplicate_events",

        "gold_path":
            f"{s3_base}/{output_prefix}gold",

        "checkpoint_key":
            f"{output_prefix}checkpoints/processed_files.json"
    }
