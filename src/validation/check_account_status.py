from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper

spark = (
    SparkSession.builder
    .appName("ValidateAccountStatus")
    .getOrCreate()
)

transactions_df = spark.read.parquet(
    "data/silver/transactions"
)

accounts_df = (
    spark.read.option("header", True)
    .csv("data/reference/accounts.csv")
)

# Prepare account status lookup
account_status_df = accounts_df.select(
    trim(col("account_id")).alias("master_account_id"),
    upper(trim(col("status"))).alias("account_status")
)

# Join transactions with Account Master
joined_df = transactions_df.join(
    account_status_df,
    trim(transactions_df["account_id"]) ==
    account_status_df["master_account_id"],
    "left"
)

# Identify transactions using inactive accounts
invalid_status_df = joined_df.filter(
    col("master_account_id").isNotNull() &
    (
        col("account_status").isNull() |
        (col("account_status") != "ACTIVE")
    )
)

print("\n===== DQ_011 ACCOUNT STATUS CHECK =====")
print("Total Silver transactions:", transactions_df.count())
print(
    "Transactions with inactive accounts:",
    invalid_status_df.count()
)

invalid_status_df.select(
    "transaction_id",
    "account_id",
    "account_status"
).show(10, truncate=False)

spark.stop()