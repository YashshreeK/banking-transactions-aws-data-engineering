
import subprocess
import sys
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


PROJECT_ROOT = Path(__file__).resolve().parents[1]

TRANSFORM_SCRIPT = (
    PROJECT_ROOT / "src/silver/transform_bronze_to_silver.py"
)

TEST_BRONZE = (
    PROJECT_ROOT / "data/test/bronze/dq014_transactions.jsonl"
)


def test_conflicting_payloads():
    # Temporary outputs protect existing Silver data
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_path = Path(temp_dir)

        silver_path = temp_path / "silver"
        quarantine_path = temp_path / "quarantine"
        audit_path = temp_path / "audit"

        # Execute the actual transformation
        result = subprocess.run(
            [
                sys.executable,
                str(TRANSFORM_SCRIPT),
                "--bronze-path", str(TEST_BRONZE),
                "--silver-path", str(silver_path),
                "--quarantine-path", str(quarantine_path),
                "--audit-path", str(audit_path),
            ],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
        )

        assert result.returncode == 0, result.stderr
        assert "Reconciliation passed: True" in result.stdout

        spark = (
            SparkSession.builder
            .master("local[*]")
            .appName("TestDQ014")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")

        try:
            silver_df = spark.read.parquet(str(silver_path))
            quarantine_df = spark.read.parquet(str(quarantine_path))

            assert silver_df.count() == 2
            assert quarantine_df.count() == 2

            # Both conflicting versions must be quarantined
            dq014_df = quarantine_df.filter(
                col("dq_error_code") == "DQ_014"
            )

            assert dq014_df.count() == 2

            dq014_ids = {
                row.event_id
                for row in dq014_df.select("event_id").collect()
            }

            assert dq014_ids == {"TEST_EVT200"}

            dq014_amounts = {
                str(row.amount)
                for row in dq014_df.select("amount").collect()
            }

            assert dq014_amounts == {"200.00", "900.00"}

            # Only expected events should enter Silver
            silver_ids = {
                row.event_id
                for row in silver_df.select("event_id").collect()
            }

            assert silver_ids == {
                "TEST_EVT100",
                "TEST_EVT300"
            }

            assert (
                "Duplicate deliveries removed: 1"
                in result.stdout
            )

            print("DQ_014 AUTOMATED TEST: PASSED")

        finally:
            spark.stop()


if __name__ == "__main__":
    test_conflicting_payloads()
