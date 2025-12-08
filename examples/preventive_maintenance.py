"""
Example: Preventive Maintenance (PM) Analysis

This example demonstrates how to analyze preventive maintenance work orders
to track compliance and identify trends.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, year, month, dayofmonth
from maximo_connector import MaximoDataSource
from datetime import datetime, timedelta

# Create Spark session
spark = SparkSession.builder \
    .appName("Preventive Maintenance Analysis") \
    .master("local[*]") \
    .getOrCreate()

# Register the Maximo data source
spark.dataSource.register(MaximoDataSource)

# Configuration
MAXIMO_URL = "https://your-maximo-instance.com"
USERNAME = "your_username"
PASSWORD = "your_password"

print("=" * 80)
print("PREVENTIVE MAINTENANCE ANALYSIS")
print("=" * 80)

# Define date range (last 12 months)
end_date = datetime.now()
start_date = end_date - timedelta(days=365)

# Read completed PM work orders
print("\n1. Reading completed PM work orders...")
pm_df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.objectstructure", "MXWODETAIL") \
    .option("maximo.worktype", "PM") \
    .option("maximo.status", "COMP,CLOSE") \
    .option("maximo.startdate", start_date.strftime("%Y-%m-%d")) \
    .option("maximo.enddate", end_date.strftime("%Y-%m-%d")) \
    .load()

pm_df.cache()

print(f"\nTotal completed PM work orders: {pm_df.count()}")

# Analysis 1: PM work orders by asset
print("\n2. Top 10 Assets by PM Count:")
pm_df.groupBy("assetnum", "location") \
    .agg(count("*").alias("pm_count")) \
    .orderBy("pm_count", ascending=False) \
    .show(10)

# Analysis 2: PM completion trends by month
print("\n3. PM Completion Trend by Month:")
pm_df.withColumn("year", year(col("actfinish"))) \
    .withColumn("month", month(col("actfinish"))) \
    .groupBy("year", "month") \
    .agg(count("*").alias("pm_completed")) \
    .orderBy("year", "month") \
    .show()

# Analysis 3: Average PM costs
print("\n4. Average PM Costs:")
pm_df.select(
    avg("actlabcost").alias("avg_labor_cost"),
    avg("actmatcost").alias("avg_material_cost"),
    avg(col("actlabcost") + col("actmatcost")).alias("avg_total_cost")
).show()

# Analysis 4: PM by crew performance
print("\n5. PM Completion by Crew:")
pm_df.groupBy("crew") \
    .agg(
        count("*").alias("pm_count"),
        avg("actlabhrs").alias("avg_hours")
    ) \
    .orderBy("pm_count", ascending=False) \
    .show()

# Read scheduled PM work orders
print("\n6. Reading scheduled PM work orders...")
scheduled_pm_df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.worktype", "PM") \
    .option("maximo.status", "WAPPR,APPR,WSCH") \
    .option("maximo.fields", "wonum,description,schedstart,assetnum,location,priority") \
    .load()

print(f"\nScheduled PM work orders: {scheduled_pm_df.count()}")

print("\n7. Upcoming PM Work Orders:")
scheduled_pm_df.orderBy("schedstart").show(10, truncate=False)

# Cleanup
pm_df.unpersist()
spark.stop()

print("\n" + "=" * 80)
print("PM ANALYSIS COMPLETE")
print("=" * 80)

