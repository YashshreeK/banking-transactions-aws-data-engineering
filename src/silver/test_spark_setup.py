
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("BankingSilverLocal")
    .master("local[*]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("Spark version:", spark.version)
print("Spark session created successfully!")

data = [
    ("txn-001", "DEPOSIT", "609.45"),
    ("txn-002", "TRANSFER", "1500.00")
]

df = spark.createDataFrame(
    data,
    ["transaction_id", "transaction_type", "amount"]
)

df.show(truncate=False)

spark.stop()
