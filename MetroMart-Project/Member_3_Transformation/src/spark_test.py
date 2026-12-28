
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("MetroMart-Spark-Test")
    .master("local[*]")
    .getOrCreate()
)

print("Spark started successfully!")
print("Spark Version:", spark.version)

data = [
    (1, "Laptop", 50000),
    (2, "Mobile", 20000),
    (3, "Headphones", 3000)
]

df = spark.createDataFrame(
    data,
    ["product_id", "product_name", "price"]
)

df.show()

spark.stop()
