
from pyspark.sql.functions import col, to_timestamp, when, trim, lit
from pyspark.sql.types import DecimalType
from pyspark.sql.functions import countDistinct, struct
from pyspark.sql.functions import count
from pyspark.sql.functions import upper




from pyspark.sql.types import StructType, StructField, StringType

BRONZE_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("account_id", StringType(), True),
    StructField("amount", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("country", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("destination_account_id", StringType(), True),
    StructField("merchant_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("transaction_id", StringType(), True),
    StructField("transaction_timestamp", StringType(), True),
    StructField("transaction_type", StringType(), True),
])

def transform_bronze_batch(spark, bronze_path, reference_path):
    bronze_df = (spark.read.schema(BRONZE_SCHEMA)
                 .option("mode", "FAILFAST").json(bronze_path))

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
        .csv(f"{reference_path}/customers.csv")
    )

    accounts_df = (
        spark.read
        .option("header", True)
        .csv(f"{reference_path}/accounts.csv")
    )

    merchants_df = (
        spark.read
        .option("header", True)
        .csv(f"{reference_path}/merchants.csv")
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


    # Identify all transaction rows with conflicting event IDs
    conflicting_records_df = valid_df.join(
        conflicting_events_df.select("event_id"),
        on="event_id",
        how="left_semi"
    )

    # Count all affected records, not just event IDs
    conflicting_event_count = conflicting_events_df.count()
    conflicting_record_count = conflicting_records_df.count()

    print("\n===== CONFLICTING PAYLOAD ANALYSIS =====")
    print("Conflicting event IDs:", conflicting_event_count)
    print("Total conflicting transaction records:", conflicting_record_count)

    # Quarantine all records sharing a conflicting event ID
    conflicting_quarantine_df = (
        conflicting_records_df
        .withColumn("dq_error_code", lit("DQ_014"))
    )

    # Add conflicting records to existing DQ quarantine
    quarantine_df = quarantine_df.unionByName(
        conflicting_quarantine_df
    )

    # Remove conflicting event IDs from valid transactions
    valid_df = valid_df.join(
        conflicting_events_df.select("event_id"),
        on="event_id",
        how="left_anti"
    )

    print("\n===== DQ_014 QUARANTINE =====")
    print("Conflicting records quarantined:",
          conflicting_quarantine_df.count())
    print("Valid records after conflict removal:",
          valid_df.count())


    # Verify DQ_014 quarantine results
    dq014_count = quarantine_df.filter(
        col("dq_error_code") == "DQ_014"
    ).count()

    print("DQ_014 quarantine count:", dq014_count)

    quarantine_df.filter(
        col("dq_error_code") == "DQ_014"
    ).select(
        "event_id",
        "transaction_id",
        "amount",
        "dq_error_code"
    ).show(truncate=False)

    # Preview conflicting transactions
    conflicting_records_df.select(
        "event_id",
        "transaction_id",
        "amount"
    ).show(10, truncate=False)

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


    return (
        bronze_df,
        valid_df,
        deduplicated_df,
        quarantine_df,
        duplicate_audit_df
    )

