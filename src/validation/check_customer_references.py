from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

spark = SparkSession.builder \
    .appName("ValidateTransactionCustomers") \
    .getOrCreate()

# Existing Silver transactions
transactions_df = spark.read.parquet(
    "data/silver/transactions"
)

# Customer master
customers_df = spark.read.option("header", True).csv(
    "data/reference/customers.csv"
)

# Extract customer keys
customer_keys_df = customers_df.select(
    trim(col("customer_id")).alias("customer_id")
).distinct()

# Find transactions whose customer_id doesn't exist
invalid_customers_df = transactions_df.join(
    customer_keys_df,
    on="customer_id",
    how="left_anti"
)

print("\n===== DQ_008 CUSTOMER EXISTENCE CHECK =====")
print("Total Silver transactions:", transactions_df.count())
print("Transactions with invalid customer IDs:", invalid_customers_df.count())

invalid_customers_df.select(
    "transaction_id",
    "customer_id",
    "account_id"
).show(10, truncate=False)

spark.stop()