from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

spark = (
    SparkSession.builder
    .appName("ValidateAccountOwnership")
    .getOrCreate()
)

# Read Silver transactions
transactions_df = spark.read.parquet(
    "data/silver/transactions"
)

# Read Account Master
accounts_df = (
    spark.read.option("header", True)
    .csv("data/reference/accounts.csv")
)

# Prepare account-to-customer lookup
account_owners_df = accounts_df.select(
    trim(col("account_id")).alias("master_account_id"),
    trim(col("customer_id")).alias("master_customer_id")
)

# Join transactions to account owners
joined_df = transactions_df.join(
    account_owners_df,
    trim(transactions_df["account_id"]) ==
    account_owners_df["master_account_id"],
    "left"
)

# Identify mismatched ownership
invalid_ownership_df = joined_df.filter(
    col("master_account_id").isNotNull() &
    (
        col("customer_id").isNull() |
        ~col("customer_id").eqNullSafe(
            col("master_customer_id")
        )
    )
)

print("\n===== DQ_010 ACCOUNT OWNERSHIP CHECK =====")
print("Total Silver transactions:", transactions_df.count())
print(
    "Transactions with incorrect account ownership:",
    invalid_ownership_df.count()
)

invalid_ownership_df.select(
    "transaction_id",
    "customer_id",
    "account_id",
    "master_customer_id"
).show(10, truncate=False)

spark.stop()