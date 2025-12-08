"""
Basic example of using the Maximo PySpark connector to read work order data.
"""

from pyspark.sql import SparkSession
from maximo_connector import MaximoDataSource

# Create Spark session
spark = SparkSession.builder \
    .appName("Maximo Work Order Example") \
    .master("local[*]") \
    .getOrCreate()

# Register the Maximo data source
spark.dataSource.register(MaximoDataSource)

# Configuration
MAXIMO_URL = "https://your-maximo-instance.com"
USERNAME = "your_username"
PASSWORD = "your_password"

# Read all work orders
print("Reading all work orders...")
df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.objectstructure", "MXWODETAIL") \
    .load()

# Show the data
df.show(10, truncate=False)

# Print schema
print("\nSchema:")
df.printSchema()

# Basic statistics
print("\nWork order count:", df.count())

# Group by status
print("\nWork orders by status:")
df.groupBy("status").count().orderBy("count", ascending=False).show()

# Stop Spark session
spark.stop()

