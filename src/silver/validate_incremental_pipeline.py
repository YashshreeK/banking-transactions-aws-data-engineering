
from pathlib import Path

from pyspark.sql.functions import sum as spark_sum

from src.silver.checkpoint_manager import load_checkpoint

from src.silver.transform_bronze_to_silver import (
    create_spark_session
)

from src.silver.run_incremental_pipeline import (
    SILVER_PATH,
    QUARANTINE_PATH,
    AUDIT_PATH
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def main():

    processed_files = sorted(load_checkpoint())

    if not processed_files:
        raise ValueError("No committed batches found")

    spark = create_spark_session()

    try:

        bronze_paths = [
            str(
                PROJECT_ROOT
                / "data/bronze/incremental"
                / filename
            )
            for filename in processed_files
        ]

        silver_paths = [
            str(SILVER_PATH / Path(filename).stem)
            for filename in processed_files
        ]

        quarantine_paths = [
            str(QUARANTINE_PATH / Path(filename).stem)
            for filename in processed_files
        ]

        audit_paths = [
            str(AUDIT_PATH / Path(filename).stem)
            for filename in processed_files
        ]

        # Read all committed batches
        bronze_df = spark.read.json(bronze_paths)

        silver_df = spark.read.parquet(*silver_paths)

        quarantine_df = spark.read.parquet(
            *quarantine_paths
        )

        audit_df = spark.read.parquet(*audit_paths)

        # Calculate consolidated counts
        bronze_count = bronze_df.count()

        silver_count = silver_df.count()

        quarantine_count = quarantine_df.count()

        duplicate_count = (
            audit_df
            .agg(spark_sum("duplicate_count"))
            .first()[0] or 0
        )

        total_accounted = (
            silver_count
            + quarantine_count
            + duplicate_count
        )

        print("\n===== END-TO-END RECONCILIATION =====")

        print("Committed batches:", len(processed_files))
        print("Total Bronze records:", bronze_count)
        print("Total Silver records:", silver_count)
        print("Total quarantine records:", quarantine_count)
        print("Total duplicate deliveries:", duplicate_count)
        print("Total accounted records:", total_accounted)

        assert bronze_count == total_accounted, (
            "End-to-end reconciliation failed"
        )

        print("END-TO-END RECONCILIATION: PASSED")

        # Validate Silver event ID uniqueness
        unique_event_count = (
            silver_df.select("event_id").distinct().count()
        )

        print("\n===== SILVER UNIQUENESS VALIDATION =====")

        print("Silver records:", silver_count)
        print("Unique event IDs:", unique_event_count)
        print(
            "Duplicate event IDs:",
            silver_count - unique_event_count
        )

        assert silver_count == unique_event_count, (
            "Duplicate event IDs found in Silver"
        )

        print("SILVER UNIQUENESS VALIDATION: PASSED")

        # Quarantine summary
        print("\n===== QUARANTINE SUMMARY =====")

        quarantine_df.groupBy(
            "dq_error_code"
        ).count().orderBy("dq_error_code").show()

        # Duplicate audit summary
        print("\n===== DUPLICATE AUDIT SUMMARY =====")

        audit_df.groupBy(
            "duplicate_reason"
        ).agg(
            spark_sum("duplicate_count").alias(
                "total_duplicates"
            )
        ).show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
