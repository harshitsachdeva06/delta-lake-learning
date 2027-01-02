from pyspark.sql import SparkSession
from delta import DeltaTable, configure_spark_with_delta_pip


builder = (
    SparkSession.builder
    .appName("DeltaUpsertExample")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

delta_table = DeltaTable.forPath(spark, "data/delta/customers")
delta_table.update(
    condition="id = 2",
    set={"city": "'Mumbai'"}
)


spark.read.format("delta").load("data/delta/customers").show()
spark.stop()