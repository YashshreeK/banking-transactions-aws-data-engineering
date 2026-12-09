import sys
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from src.aws.config import get_config
from src.aws.s3_checkpoint_manager import S3CheckpointManager
from src.aws.glue_transform import BRONZE_SCHEMA

# --------------------------------------------------
# 1. Read committed batch data
# --------------------------------------------------

def read_committed_data(spark, base_path, processed_files, manager):
    combined_df = None
    for key in sorted(processed_files):
        batch_id = manager.get_batch_id(key)
        batch_path = f"{base_path}/{batch_id}"
        batch_df = spark.read.parquet(batch_path).withColumn(
            "batch_id", F.lit(batch_id)
        )
        combined_df = batch_df if combined_df is None else combined_df.unionByName(batch_df)
    return combined_df


def validate_bronze(spark, dq_df, silver_df, processed_files, manager):
    counts = []
    for key in sorted(processed_files):
        count = (spark.read.schema(BRONZE_SCHEMA)
                 .option("mode", "FAILFAST")
                 .json(manager.get_s3_uri(key)).count())
        counts.append((manager.get_batch_id(key), count))
    bronze_df = spark.createDataFrame(counts, ["batch_id", "actual_bronze_count"])
    comparison = bronze_df.join(dq_df, "batch_id", "full")
    comparison.select("batch_id", "actual_bronze_count", "silver_count",
                      "quarantine_count", "duplicate_count", "accounted_bronze_count").show(truncate=False)
    if comparison.filter(~F.col("actual_bronze_count").eqNullSafe(F.col("accounted_bronze_count"))).count():
        raise ValueError("Bronze reconciliation failed")
    if silver_df.count() != silver_df.select("event_id").distinct().count():
        raise ValueError("Duplicate event IDs in Silver")
    print("ACTUAL BRONZE RECORDS:", sum(count for _, count in counts))
    print("END-TO-END RECONCILIATION: PASSED")
    print("SILVER UNIQUENESS VALIDATION: PASSED")


# --------------------------------------------------
# 2. Common transaction metrics
# --------------------------------------------------

def transaction_metrics():

    return [

        F.count("*")
        .alias("total_transaction_count"),

        F.count(
            F.when(F.col("status") == "COMPLETED", 1)
        ).alias("completed_transaction_count"),

        F.count(
            F.when(F.col("status") == "REVERSED", 1)
        ).alias("reversed_transaction_count"),

        F.sum("amount")
        .alias("gross_transaction_amount"),

        F.sum(
            F.when(
                F.col("status") == "COMPLETED",
                F.col("amount")
            ).otherwise(0)
        ).alias("completed_transaction_amount"),

        F.sum(
            F.when(
                F.col("status") == "REVERSED",
                F.col("amount")
            ).otherwise(0)
        ).alias("reversed_transaction_amount"),

        F.round(F.avg("amount"), 2)
        .alias("average_transaction_amount"),

        F.min("amount")
        .alias("minimum_transaction_amount"),

        F.max("amount")
        .alias("maximum_transaction_amount")
    ]


def add_reversal_rate(df):

    return df.withColumn(
        "reversal_rate_pct",
        F.round(
            F.col("reversed_transaction_count") * 100.0
            / F.col("total_transaction_count"),
            2
        )
    )


# --------------------------------------------------
# 3. Daily transaction summary
# --------------------------------------------------

def build_daily_summary(silver_df):

    daily_df = (
        silver_df
        .groupBy("transaction_date", "currency")
        .agg(
            *transaction_metrics(),

            F.countDistinct("customer_id")
            .alias("unique_customers"),

            F.countDistinct("account_id")
            .alias("unique_accounts")
        )
    )

    return add_reversal_rate(daily_df)


# --------------------------------------------------
# 4. Customer transaction summary
# --------------------------------------------------

def build_customer_summary(silver_df):

    customer_df = (
        silver_df
        .groupBy("customer_id", "currency")
        .agg(
            *transaction_metrics(),

            F.countDistinct("account_id")
            .alias("unique_accounts"),

            F.min("transaction_timestamp")
            .alias("first_transaction_timestamp"),

            F.max("transaction_timestamp")
            .alias("last_transaction_timestamp")
        )
    )

    return add_reversal_rate(customer_df)


# --------------------------------------------------
# 5. Transaction type summary
# --------------------------------------------------

def build_transaction_type_summary(silver_df):

    transaction_type_df = (
        silver_df
        .groupBy(
            "transaction_date",
            "transaction_type",
            "currency"
        )
        .agg(
            *transaction_metrics(),

            F.countDistinct("customer_id")
            .alias("unique_customers")
        )
    )

    return add_reversal_rate(transaction_type_df)


# --------------------------------------------------
# 6. Data quality summary
# --------------------------------------------------

def build_data_quality_summary(
    spark,
    silver_df,
    quarantine_df,
    audit_df,
    processed_files,
    manager
):

    batch_df = spark.createDataFrame(
        [
            (manager.get_batch_id(filename),)
            for filename in sorted(processed_files)
        ],
        ["batch_id"]
    )

    silver_counts = (
        silver_df
        .groupBy("batch_id")
        .agg(
            F.count("*").alias("silver_count")
        )
    )

    quarantine_counts = (
        quarantine_df
        .groupBy("batch_id")
        .agg(
            F.count("*").alias("quarantine_count")
        )
    )

    duplicate_counts = (
        audit_df
        .groupBy("batch_id")
        .agg(
            F.sum("duplicate_count")
            .alias("duplicate_count")
        )
    )

    dq_df = (
        batch_df
        .join(silver_counts, "batch_id", "left")
        .join(quarantine_counts, "batch_id", "left")
        .join(duplicate_counts, "batch_id", "left")
        .fillna(
            0,
            subset=[
                "silver_count",
                "quarantine_count",
                "duplicate_count"
            ]
        )
        .withColumn(
            "accounted_bronze_count",
            F.col("silver_count")
            + F.col("quarantine_count")
            + F.col("duplicate_count")
        )
        .withColumn(
            "silver_acceptance_rate_pct",
            F.round(
                F.when(
                    F.col("accounted_bronze_count") > 0,
                    F.col("silver_count") * 100.0
                    / F.col("accounted_bronze_count")
                ),
                2
            )
        )
        .withColumn(
            "quarantine_rate_pct",
            F.round(
                F.when(
                    F.col("accounted_bronze_count") > 0,
                    F.col("quarantine_count") * 100.0
                    / F.col("accounted_bronze_count")
                ),
                2
            )
        )
        .withColumn(
            "duplicate_rate_pct",
            F.round(
                F.when(
                    F.col("accounted_bronze_count") > 0,
                    F.col("duplicate_count") * 100.0
                    / F.col("accounted_bronze_count")
                ),
                2
            )
        )
    )

    return dq_df


# --------------------------------------------------
# 7. Validate Gold transaction aggregations
# --------------------------------------------------

def validate_gold(silver_df, gold_df, table_name):

    silver_totals = (
        silver_df
        .groupBy("currency")
        .agg(
            F.count("*").alias("silver_count"),

            F.sum("amount").alias("silver_amount"),

            F.count(
                F.when(F.col("status") == "COMPLETED", 1)
            ).alias("silver_completed"),

            F.count(
                F.when(F.col("status") == "REVERSED", 1)
            ).alias("silver_reversed")
        )
    )

    gold_totals = (
        gold_df
        .groupBy("currency")
        .agg(
            F.sum("total_transaction_count")
            .alias("gold_count"),

            F.sum("gross_transaction_amount")
            .alias("gold_amount"),

            F.sum("completed_transaction_count")
            .alias("gold_completed"),

            F.sum("reversed_transaction_count")
            .alias("gold_reversed")
        )
    )

    comparison_df = silver_totals.join(
        gold_totals,
        on="currency",
        how="full"
    )

    print(f"\n===== VALIDATING {table_name} =====")

    comparison_df.show(truncate=False)

    mismatches = comparison_df.filter(
        (~F.col("silver_count").eqNullSafe(
            F.col("gold_count")
        ))
        |
        (~F.col("silver_amount").eqNullSafe(
            F.col("gold_amount")
        ))
        |
        (~F.col("silver_completed").eqNullSafe(
            F.col("gold_completed")
        ))
        |
        (~F.col("silver_reversed").eqNullSafe(
            F.col("gold_reversed")
        ))
    )

    if mismatches.count() > 0:
        raise ValueError(
            f"Gold reconciliation failed: {table_name}"
        )

    print(f"{table_name}: RECONCILIATION PASSED")


# --------------------------------------------------
# 8. Validate data quality summary
# --------------------------------------------------

def validate_data_quality(
    dq_df,
    silver_df,
    quarantine_df,
    audit_df
):

    totals = dq_df.agg(
        F.sum("silver_count").alias("silver_count"),

        F.sum("quarantine_count")
        .alias("quarantine_count"),

        F.sum("duplicate_count")
        .alias("duplicate_count"),

        F.sum("accounted_bronze_count")
        .alias("accounted_bronze_count")
    ).first()

    expected_silver = silver_df.count()

    expected_quarantine = quarantine_df.count()

    expected_duplicates = (
        audit_df.agg(F.sum("duplicate_count"))
        .first()[0] or 0
    )

    if (
        totals["silver_count"] != expected_silver
        or totals["quarantine_count"] != expected_quarantine
        or totals["duplicate_count"] != expected_duplicates
    ):
        raise ValueError(
            "Data quality summary reconciliation failed"
        )

    print("\n===== DATA QUALITY RECONCILIATION =====")

    print("Silver records:", totals["silver_count"])

    print("Quarantine records:", totals["quarantine_count"])

    print("Duplicate deliveries:", totals["duplicate_count"])

    print(
        "Accounted Bronze records:",
        totals["accounted_bronze_count"]
    )

    print("DATA QUALITY RECONCILIATION: PASSED")


# --------------------------------------------------
# 9. Main Gold pipeline
# --------------------------------------------------

def main():

    print("Starting Silver-to-Gold pipeline...")

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "MODE"])
    config = get_config(args["MODE"])
    manager = S3CheckpointManager(config)
    processed_files = manager.load_checkpoint()

    if not processed_files:
        print("No committed Silver batches found.")
        return

    print("Committed batches:", len(processed_files))

    spark = GlueContext(SparkContext.getOrCreate()).spark_session

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    try:

        silver_df = read_committed_data(
            spark,
            config["silver_path"],
            processed_files,
            manager
        )

        quarantine_df = read_committed_data(
            spark,
            config["quarantine_path"],
            processed_files,
            manager
        )

        audit_df = read_committed_data(
            spark,
            config["audit_path"],
            processed_files,
            manager
        )

        silver_df = silver_df.withColumn(
            "transaction_date",
            F.to_date("transaction_timestamp")
        )

        print("\n===== GOLD INPUT SUMMARY =====")

        print("Silver records:", silver_df.count())

        print("Quarantine records:", quarantine_df.count())

        print(
            "Duplicate deliveries:",
            audit_df.agg(
                F.sum("duplicate_count")
            ).first()[0] or 0
        )

        daily_df = build_daily_summary(silver_df)

        customer_df = build_customer_summary(silver_df)

        transaction_type_df = (
            build_transaction_type_summary(silver_df)
        )

        dq_df = build_data_quality_summary(
            spark,
            silver_df,
            quarantine_df,
            audit_df,
            processed_files,
            manager
        )

        gold_tables = {
            "daily_transaction_summary": daily_df,
            "customer_transaction_summary": customer_df,
            "transaction_type_summary": transaction_type_df,
            "data_quality_summary": dq_df
        }

        # Validate all tables before writing

        for table_name, gold_df in gold_tables.items():

            if table_name != "data_quality_summary":

                validate_gold(
                    silver_df,
                    gold_df,
                    table_name
                )

        validate_data_quality(
            dq_df,
            silver_df,
            quarantine_df,
            audit_df
        )

        validate_bronze(spark, dq_df, silver_df, processed_files, manager)

        print("\n===== WRITING GOLD TABLES =====")

        for table_name, gold_df in gold_tables.items():

            output_path = f"{config['gold_path']}/{table_name}"

            gold_df.write.mode("overwrite").parquet(
                str(output_path)
            )

            print(
                f"{table_name}: "
                f"{gold_df.count()} rows written"
            )

        print("\n===== DAILY TRANSACTION SUMMARY =====")

        daily_df.orderBy("transaction_date").show(
            truncate=False
        )

        print("\n===== TRANSACTION TYPE SUMMARY =====")

        transaction_type_df.orderBy(
            "transaction_date",
            "transaction_type"
        ).show(truncate=False)

        print("\n===== DATA QUALITY SUMMARY =====")

        dq_df.orderBy("batch_id").show(truncate=False)

        print("\n===== GOLD PIPELINE COMPLETE =====")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
