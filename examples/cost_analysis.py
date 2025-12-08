"""
Example: Cost analysis across different work order types

This example demonstrates analyzing costs across various work types
to understand maintenance spending patterns.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, avg, count, round as spark_round,
    when, coalesce
)
from maximo_connector import MaximoDataSource
from datetime import datetime, timedelta

# Create Spark session
spark = SparkSession.builder \
    .appName("Work Order Cost Analysis") \
    .master("local[*]") \
    .getOrCreate()

# Register the Maximo data source
spark.dataSource.register(MaximoDataSource)

# Configuration
MAXIMO_URL = "https://your-maximo-instance.com"
USERNAME = "your_username"
PASSWORD = "your_password"

print("=" * 80)
print("WORK ORDER COST ANALYSIS")
print("=" * 80)

# Define date range (last 12 months)
end_date = datetime.now()
start_date = end_date - timedelta(days=365)

# Read completed work orders
print("\n1. Loading completed work orders (last 12 months)...")
df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.status", "COMP,CLOSE") \
    .option("maximo.startdate", start_date.strftime("%Y-%m-%d")) \
    .option("maximo.enddate", end_date.strftime("%Y-%m-%d")) \
    .load()

# Calculate total cost for each work order
df_with_totals = df.withColumn(
    "total_cost",
    coalesce(col("actlabcost"), 0) +
    coalesce(col("actmatcost"), 0) +
    coalesce(col("acttoolcost"), 0) +
    coalesce(col("actservcost"), 0)
)

# Cache for multiple operations
df_with_totals.cache()

print(f"\nTotal work orders analyzed: {df_with_totals.count()}")

# Analysis 1: Cost breakdown by work type
print("\n2. Cost Breakdown by Work Type:")
cost_by_type = df_with_totals.groupBy("worktype") \
    .agg(
        count("*").alias("wo_count"),
        spark_round(spark_sum("actlabcost"), 2).alias("total_labor"),
        spark_round(spark_sum("actmatcost"), 2).alias("total_material"),
        spark_round(spark_sum("acttoolcost"), 2).alias("total_tool"),
        spark_round(spark_sum("actservcost"), 2).alias("total_service"),
        spark_round(spark_sum("total_cost"), 2).alias("grand_total"),
        spark_round(avg("total_cost"), 2).alias("avg_cost_per_wo")
    ) \
    .orderBy(col("grand_total").desc())

cost_by_type.show(truncate=False)

# Calculate total spending
total_spending = df_with_totals.select(
    spark_sum("total_cost").alias("total")
).collect()[0]["total"]

print(f"\n3. Total Maintenance Spending: ${total_spending:,.2f}")

# Analysis 2: Cost efficiency (cost per hour)
print("\n4. Cost Efficiency by Work Type:")
efficiency = df_with_totals \
    .filter(col("actlabhrs") > 0) \
    .groupBy("worktype") \
    .agg(
        spark_round(avg(col("total_cost") / col("actlabhrs")), 2).alias("cost_per_hour"),
        spark_round(avg("actlabhrs"), 2).alias("avg_hours")
    ) \
    .orderBy("cost_per_hour", ascending=False)

efficiency.show()

# Analysis 3: Top 10 most expensive work orders
print("\n5. Top 10 Most Expensive Work Orders:")
df_with_totals.select(
    "wonum",
    "description",
    "worktype",
    "location",
    spark_round("total_cost", 2).alias("total_cost")
) \
    .orderBy(col("total_cost").desc()) \
    .show(10, truncate=False)

# Analysis 4: Cost distribution by priority
print("\n6. Cost Distribution by Priority:")
cost_by_priority = df_with_totals.groupBy("priority") \
    .agg(
        count("*").alias("count"),
        spark_round(spark_sum("total_cost"), 2).alias("total_cost"),
        spark_round(avg("total_cost"), 2).alias("avg_cost")
    ) \
    .orderBy("priority")

cost_by_priority.show()

# Analysis 5: Labor vs Material cost comparison
print("\n7. Labor vs Material Cost Comparison:")
cost_comparison = df_with_totals.select(
    spark_sum("actlabcost").alias("total_labor"),
    spark_sum("actmatcost").alias("total_material"),
    spark_sum("acttoolcost").alias("total_tool"),
    spark_sum("actservcost").alias("total_service")
).collect()[0]

print(f"  Labor Cost:    ${cost_comparison.total_labor:,.2f}")
print(f"  Material Cost: ${cost_comparison.total_material:,.2f}")
print(f"  Tool Cost:     ${cost_comparison.total_tool:,.2f}")
print(f"  Service Cost:  ${cost_comparison.total_service:,.2f}")

# Analysis 6: Cost outliers
print("\n8. Identifying Cost Outliers:")
# Calculate average and standard deviation
stats = df_with_totals.select(
    avg("total_cost").alias("mean"),
    spark_sum((col("total_cost") - avg("total_cost")) ** 2).alias("var_sum"),
    count("*").alias("n")
).collect()[0]

mean = stats["mean"]
std_dev = (stats["var_sum"] / stats["n"]) ** 0.5
outlier_threshold = mean + (2 * std_dev)

print(f"  Average Cost: ${mean:,.2f}")
print(f"  Std Deviation: ${std_dev:,.2f}")
print(f"  Outlier Threshold (mean + 2*std): ${outlier_threshold:,.2f}")

outliers = df_with_totals.filter(col("total_cost") > outlier_threshold)
print(f"\n  Work Orders Above Threshold: {outliers.count()}")

outliers.select(
    "wonum",
    "worktype",
    "description",
    spark_round("total_cost", 2).alias("cost")
) \
    .orderBy(col("cost").desc()) \
    .show(5, truncate=False)

# Save analysis results
print("\n9. Saving analysis results...")
output_path = "/tmp/cost_analysis"

cost_by_type.write.mode("overwrite").parquet(f"{output_path}/cost_by_type")
efficiency.write.mode("overwrite").parquet(f"{output_path}/efficiency")
outliers.write.mode("overwrite").parquet(f"{output_path}/outliers")

print(f"Results saved to {output_path}/")

# Cleanup
df_with_totals.unpersist()
spark.stop()

print("\n" + "=" * 80)
print("COST ANALYSIS COMPLETE")
print("=" * 80)

