
from pyspark.sql.functions import col, struct

BUSINESS_PAYLOAD_COLUMNS = [
    "account_id",
    "amount",
    "channel",
    "country",
    "currency",
    "customer_id",
    "destination_account_id",
    "merchant_id",
    "status",
    "transaction_id",
    "transaction_timestamp",
    "transaction_type"
]

def validate_payload_schema(
    incoming_df,
    existing_silver_df
):
    payload_columns = BUSINESS_PAYLOAD_COLUMNS

    # Validate required column presence
    missing_incoming_columns = (
        set(payload_columns) - set(incoming_df.columns)
    )

    missing_silver_columns = (
        set(payload_columns) - set(existing_silver_df.columns)
    )

    if missing_incoming_columns or missing_silver_columns:
        raise ValueError(
            f"Payload schema validation failed. "
            f"Missing incoming columns: {missing_incoming_columns}, "
            f"Missing Silver columns: {missing_silver_columns}"
        )

    print("\n===== PAYLOAD SCHEMA VALIDATION =====")
    print("Required payload columns:", len(payload_columns))
    print("Missing incoming columns:", missing_incoming_columns)
    print("Missing Silver columns:", missing_silver_columns)
    print("PAYLOAD SCHEMA VALIDATION: PASSED")

    # Validate matching data types
    type_mismatches = []

    for column_name in payload_columns:

        incoming_type = (
            incoming_df.schema[column_name].dataType
        )

        silver_type = (
            existing_silver_df.schema[column_name].dataType
        )

        if incoming_type != silver_type:
            type_mismatches.append(
                (
                    column_name,
                    incoming_type.simpleString(),
                    silver_type.simpleString()
                )
            )

    print("\n===== PAYLOAD DATA TYPE VALIDATION =====")
    print("Columns validated:", len(payload_columns))
    print("Data type mismatches:", type_mismatches)

    if type_mismatches:
        raise ValueError(
            f"Payload data type mismatch: {type_mismatches}"
        )

    print("PAYLOAD DATA TYPE VALIDATION: PASSED")

def compare_event_payloads(
    incoming_df,
    existing_silver_df
):
    # Validate payload schemas before comparison
    validate_payload_schema(
        incoming_df,
        existing_silver_df
    )

    # Create incoming payload struct
    incoming_payload_df = incoming_df.select(
        "event_id",
        struct(
            *[col(c) for c in BUSINESS_PAYLOAD_COLUMNS]
        ).alias("incoming_payload")
    )

    # Create existing Silver payload struct
    silver_payload_df = existing_silver_df.select(
        "event_id",
        struct(
            *[col(c) for c in BUSINESS_PAYLOAD_COLUMNS]
        ).alias("existing_payload")
    )

    # Compare payloads for matching event IDs
    payload_comparison_df = (
        incoming_payload_df.join(
            silver_payload_df,
            on="event_id",
            how="inner"
        )
        .withColumn(
            "payload_matches",
            col("incoming_payload").eqNullSafe(
                col("existing_payload")
            )
        )
    )

    return payload_comparison_df

def filter_new_events(incoming_df, existing_silver_df):
    """
    Separate incoming transactions into:
    1. New events not present in Silver
    2. Events already present in Silver
    """

    existing_event_ids = (
        existing_silver_df
        .select("event_id")
        .distinct()
    )

    # Incoming events not previously written to Silver
    new_events_df = incoming_df.join(
        existing_event_ids,
        on="event_id",
        how="left_anti"
    )

    # Incoming events already present in Silver
    duplicate_events_df = incoming_df.join(
        existing_event_ids,
        on="event_id",
        how="left_semi"
    )

    return new_events_df, duplicate_events_df
