"""
Example: Integration with Databricks

This example demonstrates how to use the Maximo connector in Databricks
for creating dashboards and scheduled jobs.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, year, month, dayofmonth
from maximo_connector import MaximoDataSource

# Databricks notebook cell 1: Setup
print("Setting up Maximo connector...")

# Get Spark session (already available in Databricks)
spark = spark  # This is the Databricks spark session

# Register the Maximo data source
spark.dataSource.register(MaximoDataSource)

# Configuration from Databricks secrets
MAXIMO_URL = dbutils.secrets.get(scope="maximo", key="url")
USERNAME = dbutils.secrets.get(scope="maximo", key="username")
PASSWORD = dbutils.secrets.get(scope="maximo", key="password")

# Databricks notebook cell 2: Load data
print("Loading work order data from Maximo...")

# Read work orders
work_orders_df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.objectstructure", "MXWODETAIL") \
    .load()

# Add ingestion timestamp
work_orders_df = work_orders_df.withColumn("ingestion_time", current_timestamp())

# Databricks notebook cell 3: Save to Delta Lake
print("Saving to Delta Lake...")

delta_path = "/mnt/data/maximo/work_orders"

# Write to Delta Lake with merge capability
work_orders_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .save(delta_path)

# Create or replace Delta table
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS work_orders
    USING DELTA
    LOCATION '{delta_path}'
""")

print(f"Saved {work_orders_df.count()} work orders to Delta Lake")

# Databricks notebook cell 4: Create aggregated tables for dashboards
print("Creating aggregated tables...")

# Daily work order summary
daily_summary = spark.sql("""
    SELECT 
        DATE(reportdate) as report_date,
        worktype,
        status,
        COUNT(*) as work_order_count,
        AVG(actlabcost) as avg_labor_cost,
        SUM(actlabcost) as total_labor_cost
    FROM work_orders
    WHERE reportdate IS NOT NULL
    GROUP BY DATE(reportdate), worktype, status
    ORDER BY report_date DESC, work_order_count DESC
""")

daily_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("work_orders_daily_summary")

# Active outages summary
active_outages = spark.sql("""
    SELECT 
        wonum,
        description,
        priority,
        location,
        status,
        reportdate,
        crew,
        supervisor
    FROM work_orders
    WHERE worktype = 'OUTAGE'
    AND status IN ('INPRG', 'WAPPR', 'WSCH')
    ORDER BY priority, reportdate
""")

active_outages.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("active_outages")

# Databricks notebook cell 5: Display results for dashboard
print("Displaying dashboard data...")

# Display active outages
display(spark.table("active_outages"))

# Display daily summary
display(spark.table("work_orders_daily_summary"))

# Databricks notebook cell 6: Schedule this notebook
# In Databricks, go to Jobs > Create Job
# Select this notebook and schedule it to run every hour/day as needed

print("""
To schedule this job in Databricks:
1. Go to Workflows > Jobs
2. Click 'Create Job'
3. Add this notebook as a task
4. Set schedule (e.g., every 1 hour)
5. Configure alerts for failures
6. Save and run
""")

# Databricks notebook cell 7: Create sample dashboard queries
print("Sample queries for Databricks SQL dashboards:")

# Query 1: Active Outages Count
spark.sql("""
    SELECT 
        priority,
        COUNT(*) as outage_count
    FROM active_outages
    GROUP BY priority
    ORDER BY priority
""").show()

# Query 2: Work Orders by Type (Last 30 Days)
spark.sql("""
    SELECT 
        worktype,
        COUNT(*) as count,
        AVG(actlabcost) as avg_cost
    FROM work_orders
    WHERE reportdate >= DATE_SUB(CURRENT_DATE(), 30)
    GROUP BY worktype
    ORDER BY count DESC
""").show()

# Query 3: Top Locations by Work Order Volume
spark.sql("""
    SELECT 
        location,
        COUNT(*) as work_order_count,
        SUM(actlabcost + actmatcost) as total_cost
    FROM work_orders
    WHERE reportdate >= DATE_SUB(CURRENT_DATE(), 90)
    GROUP BY location
    ORDER BY work_order_count DESC
    LIMIT 10
""").show()

print("Databricks integration complete!")

