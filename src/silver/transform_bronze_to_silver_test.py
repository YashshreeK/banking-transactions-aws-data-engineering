
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, when, trim
from pyspark.sql.types import DecimalType
from pyspark.sql.functions import countDistinct, struct
from pyspark.sql.functions import count
from pyspark.sql.functions import upper

spark = (
    SparkSession.builder
    .appName("BankingBronzeToSilver")
    .master("local[*]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Step 1: Read Bronze transactions
bronze_df = spark.read.json(
    "data/test/bronze/transactions.jsonl"
)

# Step 2: Convert amount and transaction timestamp
silver_df = (
    bronze_df
    .withColumn(
        "amount",
        col("amount").cast(DecimalType(18, 2))
    )
    .withColumn(
        "transaction_timestamp",
        to_timestamp(
            col("transaction_timestamp"),
            "yyyy-MM-dd'T'HH:mm:ssX"
        )
    )
)

# Step 2A: Read master reference datasets

customers_df = (
    spark.read
    .option("header", True)
    .csv("data/reference/customers.csv")
)

accounts_df = (
    spark.read
    .option("header", True)
    .csv("data/test/accounts.csv")
)

merchants_df = (
    spark.read
    .option("header", True)
    .csv("data/reference/merchants.csv")
)

print("\n===== MASTER DATA COUNTS =====")

print("Customers:", customers_df.count())
print("Accounts:", accounts_df.count())
print("Merchants:", merchants_df.count())

# Step 3: Inspect the converted schema
print("\n===== SILVER SCHEMA =====")
silver_df.printSchema()

# Step 4: Display sample records
print("\n===== SAMPLE SILVER RECORDS =====")
silver_df.select(
    "transaction_id",
    "transaction_type",
    "amount",
    "transaction_timestamp"
).show(5, truncate=False)

# Step 5: Check conversion failures
print("\n===== CONVERSION FAILURES =====")

invalid_amount_casts = silver_df.filter(
    col("amount").isNull()
).count()

invalid_timestamp_casts = silver_df.filter(
    col("transaction_timestamp").isNull()
).count()

print("Invalid amount conversions:", invalid_amount_casts)
print("Invalid timestamp conversions:", invalid_timestamp_casts)

# DQ_008: Prepare Customer Master lookup

customer_lookup_df = customers_df.select(
    trim(col("customer_id")).alias("master_customer_id")
).distinct()

# Join Bronze/Silver transactions with Customer Master
silver_df = silver_df.join(
    customer_lookup_df,
    trim(silver_df["customer_id"]) ==
    customer_lookup_df["master_customer_id"],
    "left"
)

# DQ_009 + DQ_010: Account existence and ownership lookup

account_lookup_df = accounts_df.select(
    trim(col("account_id")).alias("master_account_id"),
    trim(col("customer_id")).alias("master_account_customer_id"),
    upper(trim(col("status"))).alias("master_account_status")
).distinct()

# Join transactions with Account Master
silver_df = silver_df.join(
    account_lookup_df,
    trim(silver_df["account_id"]) ==
    account_lookup_df["master_account_id"],
    "left"
)

# DQ_012: Prepare destination account lookup

destination_lookup_df = accounts_df.select(
    trim(col("account_id")).alias("master_destination_account_id")
).distinct()

# Join transactions with destination Account Master
silver_df = silver_df.join(
    destination_lookup_df,
    trim(silver_df["destination_account_id"]) ==
    destination_lookup_df["master_destination_account_id"],
    "left"
)

# DQ_013: Prepare Merchant Master lookup

merchant_lookup_df = merchants_df.select(
    trim(col("merchant_id")).alias("master_merchant_id")
).distinct()

# Join transactions with Merchant Master
silver_df = silver_df.join(
    merchant_lookup_df,
    trim(silver_df["merchant_id"]) ==
    merchant_lookup_df["master_merchant_id"],
    "left"
)

# Step 6: Apply data quality rule DQ_005
# DQ_002: Check missing required transaction fields

required_fields = [
    "transaction_id",
    "customer_id",
    "account_id",
    "transaction_type",
    "status"
]

missing_required_condition = None

for field in required_fields:
    condition = (
        col(field).isNull() |
        (trim(col(field)) == "")
    )

    if missing_required_condition is None:
        missing_required_condition = condition
    else:
        missing_required_condition = (
            missing_required_condition | condition
        )

validated_df = silver_df.withColumn(
    "dq_error_code",
    when(
        col("event_id").isNull() |
        (trim(col("event_id")) == ""),
        "DQ_001"
    ).when(
        missing_required_condition,
        "DQ_002"
    ).when(
        ~col("transaction_type").isin(
            "DEPOSIT",
            "WITHDRAWAL",
            "TRANSFER",
            "CARD_PAYMENT",
            "REFUND"
        ),
        "DQ_003"
    ).when(
        col("transaction_timestamp").isNull(),
        "DQ_004"
    ).when(
        col("amount").isNull() |
        (col("amount") <= 0),
        "DQ_005"
    ).when(
        (col("transaction_type") == "TRANSFER") &
        (
            col("destination_account_id").isNull() |
            (trim(col("destination_account_id")) == "")
        ),
        "DQ_006"
    ).when(
        (col("transaction_type") == "CARD_PAYMENT") &
        (
            col("merchant_id").isNull() |
            (trim(col("merchant_id")) == "")
        ),
        "DQ_007"
    ).when(
        col("master_customer_id").isNull(),
        "DQ_008"
    ).when(
        col("master_account_id").isNull(),
        "DQ_009"
    ).when(
        col("master_account_id").isNotNull() &
        (
            col("master_account_customer_id").isNull() |
            (
                trim(col("customer_id")) !=
                col("master_account_customer_id")
            )
        ),
        "DQ_010"
    ).when(
        col("master_account_id").isNotNull() &
        (
            col("master_account_status").isNull() |
            (col("master_account_status") != "ACTIVE")
        ),
        "DQ_011"
    ).when(
        (col("transaction_type") == "TRANSFER") &
        col("master_destination_account_id").isNull(),
        "DQ_012"
    ).when(
        (col("transaction_type") == "CARD_PAYMENT") &
        col("master_merchant_id").isNull(),
        "DQ_013"
    )
)

# Remove Customer Master lookup column
validated_df = validated_df.drop(
    "master_customer_id",
    "master_account_id",
    "master_account_customer_id",
    "master_account_status",
    "master_destination_account_id",
    "master_merchant_id"
)

print("\n===== DATA QUALITY RESULTS =====")

validated_df.groupBy("dq_error_code").count().show()

# Step 7: Separate valid and invalid records
valid_df = validated_df.filter(
    col("dq_error_code").isNull()
).drop("dq_error_code")

quarantine_df = validated_df.filter(
    col("dq_error_code").isNotNull()
)
# Business columns to compare
business_columns = valid_df.columns

# Compare payloads for each event_id
duplicate_check_df = (
    valid_df
    .groupBy("event_id")
    .agg(
        countDistinct(
            struct(*[col(c) for c in business_columns])
        ).alias("distinct_payload_count")
    )
)

# Event IDs with conflicting payloads
conflicting_events_df = duplicate_check_df.filter(
    col("distinct_payload_count") > 1
)

print(
    "Event IDs with conflicting payloads:",
    conflicting_events_df.count()
)

# Step 8: Reconcile counts
print("\n===== DATA QUALITY RESULTS =====")

print("Valid records:", valid_df.count())
print("Quarantined records:", quarantine_df.count())

print("\n===== QUARANTINE SAMPLE =====")

quarantine_df.select(
    "transaction_id",
    "transaction_type",
    "amount",
    "dq_error_code"
).show(5, truncate=False)


# Step 9: Deduplicate valid transactions by event_id
deduplicated_df = valid_df.dropDuplicates(["event_id"])

# Count how many times each event_id appears
duplicate_audit_df = (
    valid_df
    .groupBy("event_id")
    .agg(count("*").alias("delivery_count"))
    .filter(col("delivery_count") > 1)
    .withColumn(
        "duplicate_count",
        col("delivery_count") - 1
    )
)

print("\n===== DUPLICATE AUDIT =====")

print(
    "Event IDs delivered multiple times:",
    duplicate_audit_df.count()
)

duplicate_audit_df.show(10, truncate=False)

# Step 10: Calculate deduplication metrics
valid_count = valid_df.count()
silver_count = deduplicated_df.count()
duplicate_count = valid_count - silver_count

print("\n===== DEDUPLICATION RESULTS =====")
print("Valid records before deduplication:", valid_count)
print("Duplicate event deliveries removed:", duplicate_count)
print("Final Silver records:", silver_count)

# Step 11: Verify legitimate reversal events are preserved
reversal_count = deduplicated_df.filter(
    col("status") == "REVERSED"
).count()

print("Reversal events retained:", reversal_count)

# Step 12: Final reconciliation
bronze_count = bronze_df.count()
quarantine_count = quarantine_df.count()

print("\n===== FINAL RECONCILIATION =====")
print("Bronze records:", bronze_count)
print("Silver records:", silver_count)
print("Quarantined records:", quarantine_count)
print("Duplicate deliveries removed:", duplicate_count)

print(
    "Reconciliation passed:",
    bronze_count == silver_count + quarantine_count + duplicate_count
)

# Step 13: Write Silver transactions to Parquet

silver_output_path = "data/test/silver/transactions"

deduplicated_df.write \
    .mode("overwrite") \
    .parquet(silver_output_path)

print("\n===== SILVER PARQUET OUTPUT =====")
print("Silver Parquet files written successfully!")

# Read back the saved data
silver_check_df = spark.read.parquet(silver_output_path)

print("Silver Parquet record count:", silver_check_df.count())

silver_check_df.printSchema()

# Step 14: Write quarantined transactions to Parquet

quarantine_output_path = "data/test/quarantine/transactions"

quarantine_df.write \
    .mode("overwrite") \
    .parquet(quarantine_output_path)

print("\n===== QUARANTINE PARQUET OUTPUT =====")
print("Quarantine Parquet files written successfully!")

# Read back for verification
quarantine_check_df = spark.read.parquet(quarantine_output_path)

print(
    "Quarantine Parquet record count:",
    quarantine_check_df.count()
)

quarantine_check_df.groupBy("dq_error_code").count().show()

# Step 15: Write duplicate audit metrics to Parquet

duplicate_audit_output_path = "data/test/audit/duplicate_events"

duplicate_audit_df.write \
    .mode("overwrite") \
    .parquet(duplicate_audit_output_path)

print("\n===== DUPLICATE AUDIT PARQUET OUTPUT =====")
print("Duplicate audit Parquet files written successfully!")

# Read back for verification
duplicate_audit_check_df = spark.read.parquet(
    duplicate_audit_output_path
)

print(
    "Event IDs with duplicate deliveries:",
    duplicate_audit_check_df.count()
)

from pyspark.sql.functions import sum as spark_sum

duplicate_audit_check_df.agg(
    spark_sum("duplicate_count").alias("total_duplicate_deliveries")
).show()

# Step 16: Profile missing event IDs

from pyspark.sql.functions import trim

missing_event_id_count = bronze_df.filter(
    col("event_id").isNull() |
    (trim(col("event_id")) == "")
).count()

print("\n===== REQUIRED EVENT ID CHECK =====")
print("Records with missing event_id:", missing_event_id_count)

spark.stop()
