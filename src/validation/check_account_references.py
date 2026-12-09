from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

spark = (
    SparkSession.builder
    .appName("ValidateTransactionAccounts")
    .getOrCreate()
)

# Read existing Silver transactions
transactions_df = spark.read.parquet(
    "data/silver/transactions"
)

# Read Account Master
accounts_df = spark.read.option("header", True).csv(
    "data/reference/accounts.csv"
)

# Prepare account lookup keys
account_keys_df = accounts_df.select(
    trim(col("account_id")).alias("account_id")
).distinct()

# Find transactions referencing nonexistent accounts
invalid_accounts_df = transactions_df.join(
    account_keys_df,
    on="account_id",
    how="left_anti"
)

print("\n===== DQ_009 ACCOUNT EXISTENCE CHECK =====")
print("Total Silver transactions:", transactions_df.count())
print(
    "Transactions with invalid account IDs:",
    invalid_accounts_df.count()
)

invalid_accounts_df.select(
    "transaction_id",
    "customer_id",
    "account_id"
).show(10, truncate=False)

spark.stop()