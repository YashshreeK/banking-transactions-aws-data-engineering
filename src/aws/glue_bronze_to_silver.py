import sys
from urllib.parse import urlparse
from pyspark.context import SparkContext
from pyspark.sql.functions import col, lit, sum as spark_sum
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from src.aws.config import get_config
from src.aws.s3_checkpoint_manager import S3CheckpointManager
from src.aws.glue_transform import transform_bronze_batch
from src.silver.incremental_dedup import filter_new_events, compare_event_payloads

def process_batch(spark, bronze_file, processed_files, config, manager):

    batch_name = manager.get_batch_id(bronze_file)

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
        manager.get_s3_uri(bronze_file),
        config["reference_path"]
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
        f'{config["silver_path"]}/{manager.get_batch_id(filename)}'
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
    print("Batch filename:", bronze_file)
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
    silver_batch_path = f'{config["silver_path"]}/{batch_name}'

    quarantine_batch_path = (
        f'{config["quarantine_path"]}/{batch_name}'
    )

    audit_batch_path = f'{config["audit_path"]}/{batch_name}'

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
        processed_files | {bronze_file}
    )

    manager.save_checkpoint(updated_processed_files)

    print("Checkpoint update: SUCCESS")
    print(f"BATCH COMMITTED: {batch_name}")

    return updated_processed_files


def main():
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "MODE"])
    config = get_config(args["MODE"])
    manager = S3CheckpointManager(config)
    context = GlueContext(SparkContext.getOrCreate())
    spark = context.spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    job = Job(context)
    job.init(args["JOB_NAME"], args)
    processed = manager.load_checkpoint()
    for key in sorted(processed):
        batch_id = manager.get_batch_id(key)
        for name in ("silver_path", "quarantine_path", "audit_path"):
            uri = urlparse(f"{config[name]}/{batch_id}/")
            result = manager.s3.list_objects_v2(
                Bucket=uri.netloc, Prefix=uri.path.lstrip("/"))
            if not any(o["Key"].endswith(".parquet") for o in result.get("Contents", [])):
                raise FileNotFoundError(f"Missing committed Parquet output: {uri.geturl()}")
    pending = [key for key in manager.discover_bronze_files() if key not in processed]
    print("Previously processed files:", len(processed))
    print("Pending Bronze files:", len(pending))
    if not pending:
        print("No new Bronze files found.")
    for key in pending:
        processed = process_batch(spark, key, processed, config, manager)
    print("Total committed batches:", len(processed))
    job.commit()

if __name__ == "__main__":
    main()
