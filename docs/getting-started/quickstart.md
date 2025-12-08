# Quick Start Guide

This guide will help you get started with the Maximo PySpark connector in minutes.

## Basic Setup

### 1. Import and Register

First, import the necessary modules and register the data source:

```python
from pyspark.sql import SparkSession
from maximo_connector import MaximoDataSource

# Create Spark session
spark = SparkSession.builder \
    .appName("maximo-quickstart") \
    .getOrCreate()

# Register the Maximo data source
spark.dataSource.register(MaximoDataSource)
```

### 2. Connect to Maximo

Connect to your Maximo instance and read work orders:

```python
# Basic connection
df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .load()

# Display the data
df.show(10)
```

### 3. Explore the Data

```python
# Print schema
df.printSchema()

# Count work orders
print(f"Total work orders: {df.count()}")

# Group by status
df.groupBy("status").count().show()

# Group by work type
df.groupBy("worktype").count().show()
```

## Common Patterns

### Filter by Work Type

```python
# Get outage work orders only
outage_df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.worktype", "OUTAGE") \
    .load()
```

### Filter by Status

```python
# Get in-progress work orders
active_df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.status", "INPRG,WAPPR") \
    .load()
```

### Filter by Priority

```python
# Get high-priority work orders
priority_df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.priority", "1,2") \
    .load()
```

### Select Specific Fields

```python
# Get only specific fields
df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.fields", "wonum,description,status,priority,reportdate") \
    .load()
```

### Date Range Filtering

```python
from datetime import datetime, timedelta

# Get work orders from last 30 days
end_date = datetime.now()
start_date = end_date - timedelta(days=30)

df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.startdate", start_date.strftime("%Y-%m-%d")) \
    .option("maximo.enddate", end_date.strftime("%Y-%m-%d")) \
    .load()
```

## Using Environment Variables

For better security, use environment variables for credentials:

```python
import os

maximo_url = os.getenv("MAXIMO_URL")
username = os.getenv("MAXIMO_USERNAME")
password = os.getenv("MAXIMO_PASSWORD")

df = spark.read.format("maximo") \
    .option("maximo.url", maximo_url) \
    .option("maximo.username", username) \
    .option("maximo.password", password) \
    .load()
```

Set the environment variables:

```bash
export MAXIMO_URL="https://your-maximo-instance.com"
export MAXIMO_USERNAME="your_username"
export MAXIMO_PASSWORD="your_password"
```

## Using API Key Authentication

If your Maximo instance supports API keys:

```python
df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.apikey", "your_api_key") \
    .load()
```

## Complete Example

Here's a complete example that reads outage work orders and analyzes them:

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg
from maximo_connector import MaximoDataSource

# Setup
spark = SparkSession.builder \
    .appName("outage-analysis") \
    .getOrCreate()

spark.dataSource.register(MaximoDataSource)

# Read outage work orders
df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.worktype", "OUTAGE") \
    .option("maximo.status", "INPRG,WAPPR,COMP") \
    .load()

# Analysis
print("Outage Work Orders Summary")
print("=" * 50)

print(f"\nTotal outages: {df.count()}")

print("\nOutages by Priority:")
df.groupBy("priority") \
    .agg(count("*").alias("count")) \
    .orderBy("priority") \
    .show()

print("\nOutages by Status:")
df.groupBy("status") \
    .agg(count("*").alias("count")) \
    .orderBy("count", ascending=False) \
    .show()

print("\nAverage Labor Hours:")
df.select(avg("actlabhrs").alias("avg_hours")).show()

# Save results
df.write.mode("overwrite").parquet("/tmp/outage_data")

spark.stop()
```

## Next Steps

- Learn about [Configuration Options](configuration.md)
- Explore [Usage Examples](../examples/outage-restoration.md)
- Check the [API Reference](../api/datasource.md)

