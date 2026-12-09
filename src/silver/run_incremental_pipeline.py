
from pathlib import Path

from pyspark.sql.functions import (
    col,
    lit,
    sum as spark_sum
)

from src.silver.incremental_dedup import (
    filter_new_events,
    compare_event_payloads
)

from src.silver.checkpoint_manager import (
    get_unprocessed_files,
    load_checkpoint,
    save_checkpoint
)

from src.silver.transform_bronze_to_silver import (
    create_spark_session,
    transform_bronze_batch
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_PATH = (
    PROJECT_ROOT / "data/incremental_output/silver/transactions"
)

QUARANTINE_PATH = (
    PROJECT_ROOT / "data/incremental_output/quarantine/transactions"
)

AUDIT_PATH = (
    PROJECT_ROOT / "data/incremental_output/audit/duplicate_events"
)


def process_batch(spark, bronze_file, processed_files):

    batch_name = bronze_file.stem

    print(f"\n===== PROCESSING {batch_name} =====")

    # 1. Transform incoming Bronze batch
    (
        bronze_df,
        valid_df,
        silver_df,
        quarantine_df,
        duplicate_audit_df
    ) = transform_bronze_batch(
        spark,
        str(bronze_file)
    )

    bronze_count = bronze_df.count()
    silver_count = silver_df.count()
    quarantine_count = quarantine_df.count()

    within_batch_duplicates = (
        valid_df.count() - silver_count
    )

    if bronze_count != (
        silver_count
        + quarantine_count
        + within_batch_duplicates
    ):
        raise ValueError("Within-batch reconciliation failed")

    # Standardize within-batch duplicate audit
    final_duplicate_audit_df = (
        duplicate_audit_df.withColumn(
            "duplicate_reason",
            lit("WITHIN_BATCH_IDENTICAL")
        )
    )

    cross_batch_duplicates = 0
    cross_batch_conflicts = 0

    # 2. Identify previously committed Silver paths
    committed_silver_paths = [
        str(SILVER_PATH / Path(filename).stem)
        for filename in sorted(processed_files)
    ]

    # 3. Handle initial load
    if not committed_silver_paths:

        print("Load type: INITIAL LOAD")

        final_silver_df = silver_df
        final_quarantine_df = quarantine_df

    # 4. Handle incremental load
    else:

        print("Load type: INCREMENTAL LOAD")

        print(
            "Previously committed batches:",
            len(committed_silver_paths)
        )

        existing_silver_df = spark.read.parquet(
            *committed_silver_paths
        )

        # Ensure historical Silver has unique event IDs
        if (
            existing_silver_df.count()
            != existing_silver_df.select(
                "event_id"
            ).distinct().count()
        ):
            raise ValueError(
                "Duplicate event IDs found in committed Silver"
            )

        # Separate new and overlapping event IDs
        new_events_df, existing_events_df = (
            filter_new_events(
                silver_df,
                existing_silver_df
            )
        )

        # Compare complete business payloads
        payload_comparison_df = compare_event_payloads(
            existing_events_df,
            existing_silver_df
        )

        identical_event_ids_df = (
            payload_comparison_df
            .filter(col("payload_matches") == True)
            .select("event_id")
            .distinct()
        )

        conflicting_event_ids_df = (
            payload_comparison_df
            .filter(col("payload_matches") == False)
            .select("event_id")
            .distinct()
        )

        # Cross-batch conflicting transactions
        cross_batch_quarantine_df = (
            existing_events_df.join(
                conflicting_event_ids_df,
                on="event_id",
                how="left_semi"
            )
            .withColumn(
                "dq_error_code",
                lit("DQ_014")
            )
        )

        # Cross-batch identical duplicate audit
        cross_batch_duplicate_audit_df = (
            existing_events_df.join(
                identical_event_ids_df,
                on="event_id",
                how="left_semi"
            )
            .select("event_id")
            .withColumn(
                "delivery_count",
                lit(1).cast("long")
            )
            .withColumn(
                "duplicate_count",
                lit(1).cast("long")
            )
            .withColumn(
                "duplicate_reason",
                lit("CROSS_BATCH_IDENTICAL")
            )
        )

        cross_batch_duplicates = (
            cross_batch_duplicate_audit_df.count()
        )

        cross_batch_conflicts = (
            cross_batch_quarantine_df.count()
        )

        # Combine final outputs
        final_silver_df = new_events_df

        final_quarantine_df = (
            quarantine_df.unionByName(
                cross_batch_quarantine_df
            )
        )

        final_duplicate_audit_df = (
            final_duplicate_audit_df.unionByName(
                cross_batch_duplicate_audit_df
            )
        )

    # 5. Final reconciliation
    final_silver_count = final_silver_df.count()

    final_quarantine_count = (
        final_quarantine_df.count()
    )

    total_duplicate_deliveries = (
        final_duplicate_audit_df
        .agg(spark_sum("duplicate_count"))
        .first()[0] or 0
    )

    if total_duplicate_deliveries != (
        within_batch_duplicates
        + cross_batch_duplicates
    ):
        raise ValueError(
            "Duplicate audit reconciliation failed"
        )

    total_accounted_records = (
        final_silver_count
        + final_quarantine_count
        + total_duplicate_deliveries
    )

    print("\n===== FINAL INCREMENTAL RECONCILIATION =====")
    print("Batch filename:", bronze_file.name)
    print("Bronze records:", bronze_count)
    print("Final Silver records:", final_silver_count)
    print("Final quarantine records:", final_quarantine_count)
    print("Within-batch duplicates:", within_batch_duplicates)
    print("Cross-batch duplicates:", cross_batch_duplicates)
    print("Cross-batch conflicts:", cross_batch_conflicts)
    print("Total duplicate deliveries:", total_duplicate_deliveries)
    print("Total accounted records:", total_accounted_records)

    if bronze_count != total_accounted_records:
        raise ValueError(
            f"Reconciliation failed for {batch_name}"
        )

    print("FINAL INCREMENTAL RECONCILIATION: PASSED")

    # 6. Define deterministic batch-specific paths
    silver_batch_path = SILVER_PATH / batch_name

    quarantine_batch_path = (
        QUARANTINE_PATH / batch_name
    )

    audit_batch_path = AUDIT_PATH / batch_name

    # 7. Write all three Parquet outputs
    print("\n===== WRITING BATCH OUTPUTS =====")

    final_silver_df.write.mode("overwrite").parquet(
        str(silver_batch_path)
    )

    print("Silver write: SUCCESS")

    final_quarantine_df.write.mode("overwrite").parquet(
        str(quarantine_batch_path)
    )

    print("Quarantine write: SUCCESS")

    final_duplicate_audit_df.write.mode("overwrite").parquet(
        str(audit_batch_path)
    )

    print("Duplicate audit write: SUCCESS")

    # 8. Update checkpoint only after successful writes
    updated_processed_files = (
        processed_files | {bronze_file.name}
    )

    save_checkpoint(updated_processed_files)

    print("Checkpoint update: SUCCESS")
    print(f"BATCH COMMITTED: {batch_name}")

    return updated_processed_files


def main():

    print(
        "Starting incremental Bronze-to-Silver pipeline..."
    )

    processed_files = load_checkpoint()

    # Verify previously committed output directories exist
    for filename in processed_files:

        batch_name = Path(filename).stem

        for output_path in (
            SILVER_PATH,
            QUARANTINE_PATH,
            AUDIT_PATH
        ):
            if not (output_path / batch_name).is_dir():
                raise FileNotFoundError(
                    f"Missing committed output: "
                    f"{output_path / batch_name}"
                )

    unprocessed_files = get_unprocessed_files()

    print(
        "Previously processed files:",
        len(processed_files)
    )

    print(
        "Pending Bronze files:",
        len(unprocessed_files)
    )

    if not unprocessed_files:
        print("No new Bronze files found.")
        return

    spark = create_spark_session()

    try:

        for bronze_file in unprocessed_files:

            processed_files = process_batch(
                spark,
                bronze_file,
                processed_files
            )

    finally:

        spark.stop()

    print("\n===== INCREMENTAL PIPELINE COMPLETE =====")

    print(
        "Total committed batches:",
        len(processed_files)
    )


if __name__ == "__main__":
    main()
