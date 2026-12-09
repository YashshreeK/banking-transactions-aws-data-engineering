from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

spark = (
    SparkSession.builder
    .appName("ValidateTransferDestinationAccounts")
    .getOrCreate()
)

transactions_df = spark.read.parquet(
    "data/silver/transactions"
)

accounts_df = (
    spark.read.option("header", True)
    .csv("data/reference/accounts.csv")
)

# Only transfer transactions
transfers_df = transactions_df.filter(
    col("transaction_type") == "TRANSFER"
)

# Prepare destination account lookup
destination_keys_df = accounts_df.select(
    trim(col("account_id")).alias("destination_account_id")
).distinct()

# Find transfers whose destination account is missing
invalid_destinations_df = transfers_df.join(
    destination_keys_df,
    on="destination_account_id",
    how="left_anti"
)

print("\n===== DQ_012 DESTINATION ACCOUNT CHECK =====")
print("Total Silver transactions:", transactions_df.count())
print("Total transfers:", transfers_df.count())
print(
    "Transfers with nonexistent destination accounts:",
    invalid_destinations_df.count()
)

invalid_destinations_df.select(
    "transaction_id",
    "account_id",
    "destination_account_id"
).show(10, truncate=False)

spark.stop()