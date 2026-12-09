from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

spark = (
    SparkSession.builder
    .appName("ValidateMerchantReferences")
    .getOrCreate()
)

# Read existing Silver transactions
transactions_df = spark.read.parquet(
    "data/silver/transactions"
)

# Read Merchant Master
merchants_df = (
    spark.read.option("header", True)
    .csv("data/reference/merchants.csv")
)

# Filter card payment transactions
card_payments_df = transactions_df.filter(
    col("transaction_type") == "CARD_PAYMENT"
)

# Prepare merchant lookup keys
merchant_keys_df = merchants_df.select(
    trim(col("merchant_id")).alias("merchant_id")
).distinct()

# Find card payments with nonexistent merchant IDs
invalid_merchants_df = card_payments_df.join(
    merchant_keys_df,
    on="merchant_id",
    how="left_anti"
)

print("\n===== DQ_013 MERCHANT EXISTENCE CHECK =====")
print("Total Silver transactions:", transactions_df.count())
print("Total card payments:", card_payments_df.count())
print(
    "Card payments with nonexistent merchant IDs:",
    invalid_merchants_df.count()
)

invalid_merchants_df.select(
    "transaction_id",
    "merchant_id",
    "amount"
).show(10, truncate=False)

spark.stop()