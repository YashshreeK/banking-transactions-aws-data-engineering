
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("BankingBronzeToSilver")
    .master("local[*]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read raw Bronze JSON events
bronze_df = (
    spark.read
    .option("multiLine", "false")
    .json("data/sample_events/transactions.jsonl")
)

print("\n===== BRONZE SCHEMA =====")
bronze_df.printSchema()

print("\n===== TOTAL BRONZE RECORDS =====")
print("Total records:", bronze_df.count())

print("\n===== SAMPLE TRANSACTIONS =====")
bronze_df.select(
    "event_id",
    "transaction_id",
    "transaction_type",
    "amount",
    "transaction_timestamp",
    "status"
).show(5, truncate=False)

spark.stop()
