from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


#  with this got error as We are trying to run delta lake in local using pyspark
# builder = (
#     SparkSession.builder
#     .appName("ParquetVsDelta")
#     .master("local[*]")
# )

# spark = configure_spark_with_delta_pip(builder).getOrCreate()

builder = (
    SparkSession.builder
    .appName("ParquetVsDelta")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()
data = [
    (1, "Amit", "Delhi"),
    (2, "Rahul", "Jaipur"),
    (3, "Priya", "Mumbai"),
]
insert_data = [
    (4, "Neha", "Pune")
]

columns = ["id", "name", "city"]

df = spark.createDataFrame(data, columns)
insert_df = spark.createDataFrame(insert_data, columns) 
# print("\n=== DATA ===")
# df.show()
# insert_df.show()

# Write Parquet
# df.write.mode("overwrite").parquet("data/parquet/customers")

# Write Delta
# df.write.format("delta").mode("overwrite").save("data/delta/customers")
# insert_df.write.format("delta").mode("append").save("data/delta/customers")

# print("\n=== PARQUET ===")
# spark.read.parquet("data/parquet/customers").show()

# print("\n=== DELTA ===")
# spark.read.format("delta").load("data/delta/customers").show()

# print("\n=== DELTA Append ===")
# spark.read.format("delta").load("data/delta/customers").show()

print("\n=== VERSION 0 ===")
spark.read.format("delta") \
    .option("versionAsOf", 0) \
    .load("data/delta/customers") \
    .show()

print("\n=== VERSION 1 ===")
spark.read.format("delta") \
    .option("versionAsOf", 1) \
    .load("data/delta/customers") \
    .show()

from delta.tables import DeltaTable

delta_table = DeltaTable.forPath(
    spark,
    "data/delta/customers"
)

print("\n=== TABLE HISTORY ===")
delta_table.history().show(truncate=False)

spark.stop()