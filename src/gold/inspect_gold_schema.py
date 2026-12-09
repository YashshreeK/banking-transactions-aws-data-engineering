from pathlib import Path
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("InspectGoldSchema")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

gold_path = Path("data/gold")

tables = [
    "daily_transaction_summary",
    "customer_transaction_summary",
    "transaction_type_summary",
    "data_quality_summary"
]

for table in tables:
    table_path = gold_path / table

    print(f"\n===== {table} =====")

    df = spark.read.parquet(str(table_path))
    df.printSchema()

spark.stop()