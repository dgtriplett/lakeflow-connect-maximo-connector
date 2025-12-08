"""
Example: Advanced filtering and multi-type analysis

This example shows how to work with multiple work order types
and perform complex filtering operations.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, avg, sum as spark_sum
from maximo_connector import MaximoDataSource

# Create Spark session
spark = SparkSession.builder \
    .appName("Multi-Type Work Order Analysis") \
    .master("local[*]") \
    .getOrCreate()

# Register the Maximo data source
spark.dataSource.register(MaximoDataSource)

# Configuration
MAXIMO_URL = "https://your-maximo-instance.com"
USERNAME = "your_username"
PASSWORD = "your_password"

print("=" * 80)
print("MULTI-TYPE WORK ORDER ANALYSIS")
print("=" * 80)

# Example 1: Emergency Work Orders
print("\n1. EMERGENCY WORK ORDERS (Priority 1-2)")
emergency_df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.worktype", "EM") \
    .option("maximo.priority", "1,2") \
    .option("maximo.status", "INPRG,WAPPR") \
    .load()

print(f"Active emergency work orders: {emergency_df.count()}")
emergency_df.select("wonum", "description", "priority", "status", "location").show(10, truncate=False)

# Example 2: Corrective Maintenance with custom filter
print("\n2. CORRECTIVE MAINTENANCE (High Value)")
cm_df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.worktype", "CM") \
    .option("maximo.filter", "(estlabcost + estmatcost) > 5000") \
    .load()

print(f"High-value corrective maintenance orders: {cm_df.count()}")

# Example 3: Compare multiple work types
print("\n3. WORK TYPE COMPARISON")

work_types = ["OUTAGE", "PM", "CM", "EM", "INSP"]

for wtype in work_types:
    df = spark.read.format("maximo") \
        .option("maximo.url", MAXIMO_URL) \
        .option("maximo.username", USERNAME) \
        .option("maximo.password", PASSWORD) \
        .option("maximo.worktype", wtype) \
        .option("maximo.status", "COMP,CLOSE") \
        .option("maximo.fields", "wonum,actlabcost,actmatcost,actlabhrs") \
        .load()
    
    stats = df.select(
        avg("actlabcost").alias("avg_labor"),
        avg("actmatcost").alias("avg_material"),
        avg("actlabhrs").alias("avg_hours")
    ).collect()[0]
    
    print(f"\n{wtype}:")
    print(f"  Avg Labor Cost: ${stats.avg_labor:.2f}" if stats.avg_labor else "  Avg Labor Cost: N/A")
    print(f"  Avg Material Cost: ${stats.avg_material:.2f}" if stats.avg_material else "  Avg Material Cost: N/A")
    print(f"  Avg Labor Hours: {stats.avg_hours:.2f}" if stats.avg_hours else "  Avg Labor Hours: N/A")

# Example 4: Cost analysis by work type
print("\n4. COST ANALYSIS BY WORK TYPE")

all_work_df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.status", "COMP,CLOSE") \
    .option("maximo.fields", "worktype,actlabcost,actmatcost,acttoolcost") \
    .load()

all_work_df.groupBy("worktype") \
    .agg(
        count("*").alias("count"),
        spark_sum("actlabcost").alias("total_labor"),
        spark_sum("actmatcost").alias("total_material"),
        spark_sum("acttoolcost").alias("total_tool")
    ) \
    .orderBy("total_labor", ascending=False) \
    .show()

# Example 5: Using API key authentication
print("\n5. USING API KEY AUTHENTICATION")

api_df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.apikey", "your_api_key_here") \
    .option("maximo.worktype", "OUTAGE") \
    .option("maximo.fields", "wonum,status,priority") \
    .load()

print(f"Records fetched with API key: {api_df.count()}")

spark.stop()

print("\n" + "=" * 80)
print("MULTI-TYPE ANALYSIS COMPLETE")
print("=" * 80)

