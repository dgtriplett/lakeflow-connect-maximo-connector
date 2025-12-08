"""
Example: Reading outage restoration work orders for utility companies.

This example demonstrates how to read and analyze active outage work orders
from IBM Maximo for utility outage restoration operations.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, sum as spark_sum, datediff, current_date
from maximo_connector import MaximoDataSource

# Create Spark session
spark = SparkSession.builder \
    .appName("Outage Restoration Dashboard") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

# Register the Maximo data source
spark.dataSource.register(MaximoDataSource)

# Configuration
MAXIMO_URL = "https://your-maximo-instance.com"
USERNAME = "your_username"
PASSWORD = "your_password"

print("=" * 80)
print("UTILITY OUTAGE RESTORATION DASHBOARD")
print("=" * 80)

# Read active outage work orders
print("\n1. Reading active outage restoration work orders...")
outage_df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.objectstructure", "MXWODETAIL") \
    .option("maximo.worktype", "OUTAGE") \
    .option("maximo.status", "INPRG,WAPPR,WSCH") \
    .option("maximo.fields", "wonum,description,status,priority,location,reportdate,actstart,crew,supervisor") \
    .load()

# Cache the dataframe for multiple operations
outage_df.cache()

print(f"\nTotal active outage work orders: {outage_df.count()}")

# Show sample outages
print("\nSample outage work orders:")
outage_df.select("wonum", "description", "status", "priority", "location", "crew") \
    .show(10, truncate=False)

# Analysis 1: Outages by priority
print("\n2. Outages by Priority Level:")
outage_df.groupBy("priority") \
    .agg(count("*").alias("count")) \
    .orderBy("priority") \
    .show()

# Analysis 2: Outages by status
print("\n3. Outages by Status:")
outage_df.groupBy("status") \
    .agg(count("*").alias("count")) \
    .orderBy("count", ascending=False) \
    .show()

# Analysis 3: Outages by crew
print("\n4. Active Outages by Crew:")
outage_df.groupBy("crew") \
    .agg(count("*").alias("active_outages")) \
    .orderBy("active_outages", ascending=False) \
    .show()

# Analysis 4: High priority outages (Priority 1 & 2)
print("\n5. HIGH PRIORITY OUTAGES (Priority 1-2):")
high_priority = outage_df.filter(col("priority") <= 2)
print(f"Total high priority outages: {high_priority.count()}")
high_priority.select("wonum", "description", "priority", "location", "status", "supervisor") \
    .show(truncate=False)

# Read historical outage data for trend analysis
print("\n6. Reading completed outage work orders (last 30 days)...")
from datetime import datetime, timedelta

end_date = datetime.now()
start_date = end_date - timedelta(days=30)

completed_outage_df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.objectstructure", "MXWODETAIL") \
    .option("maximo.worktype", "OUTAGE") \
    .option("maximo.status", "COMP,CLOSE") \
    .option("maximo.startdate", start_date.strftime("%Y-%m-%d")) \
    .option("maximo.enddate", end_date.strftime("%Y-%m-%d")) \
    .option("maximo.fields", "wonum,reportdate,actstart,actfinish,actlabhrs,actlabcost") \
    .load()

print(f"\nCompleted outages in last 30 days: {completed_outage_df.count()}")

# Calculate average restoration time
print("\n7. Restoration Metrics (Last 30 Days):")
completed_outage_df.select(
    avg("actlabhrs").alias("avg_labor_hours"),
    avg("actlabcost").alias("avg_labor_cost"),
    spark_sum("actlabcost").alias("total_labor_cost")
).show()

# Save results to parquet for further analysis
output_path = "/tmp/outage_dashboard"
print(f"\n8. Saving results to {output_path}...")

outage_df.write.mode("overwrite").parquet(f"{output_path}/active_outages")
completed_outage_df.write.mode("overwrite").parquet(f"{output_path}/completed_outages")

print("\nDashboard data saved successfully!")

# Cleanup
outage_df.unpersist()
spark.stop()

print("\n" + "=" * 80)
print("OUTAGE RESTORATION DASHBOARD COMPLETE")
print("=" * 80)

