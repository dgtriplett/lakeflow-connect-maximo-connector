"""
Example: Using Maximo Connector with LakeFlow Connect Framework

This example demonstrates how to use the refactored Maximo connector
that follows the LakeFlow Community Connectors template.
"""

from pyspark.sql import SparkSession
from sources.maximo import MaximoConnector
import os

# Create Spark session
spark = SparkSession.builder \
    .appName("LakeFlow Maximo Example") \
    .master("local[*]") \
    .getOrCreate()

print("=" * 80)
print("LAKEFLOW CONNECT - MAXIMO CONNECTOR EXAMPLE")
print("=" * 80)

# Configuration options
options = {
    "url": os.getenv("MAXIMO_URL", "https://your-maximo-instance.com"),
    "username": os.getenv("MAXIMO_USERNAME", "your_username"),
    "password": os.getenv("MAXIMO_PASSWORD", "your_password"),
    "objectstructure": "MXWODETAIL",
    "worktype": "OUTAGE",
    "status": "INPRG,WAPPR",
    "pagesize": "100",
}

print("\n1. Initializing Maximo Connector...")
try:
    connector = MaximoConnector(spark=spark, options=options)
    print(f"   ✅ Connector initialized: {connector.name()}")
except Exception as e:
    print(f"   ❌ Failed to initialize: {e}")
    spark.stop()
    exit(1)

print("\n2. Validating options...")
try:
    connector.validate_options()
    print("   ✅ Options validated successfully")
except ValueError as e:
    print(f"   ❌ Validation failed: {e}")
    spark.stop()
    exit(1)

print("\n3. Getting schema...")
schema = connector.get_schema()
print(f"   ✅ Schema has {len(schema.fields)} fields")
print(f"   Fields: {', '.join([f.name for f in schema.fields[:10]])}...")

print("\n4. Reading batch data...")
try:
    df = connector.read_batch()
    print(f"   ✅ Successfully read {df.count()} records")
    
    print("\n5. Sample data:")
    df.select("wonum", "description", "status", "worktype", "priority").show(5, truncate=False)
    
    print("\n6. Work order statistics:")
    df.groupBy("status").count().show()
    df.groupBy("worktype").count().show()
    
except Exception as e:
    print(f"   ❌ Failed to read data: {e}")
    print(f"   This is expected if Maximo is not accessible")

print("\n7. Connector metadata:")
metadata = connector.get_metadata()
for key, value in metadata.items():
    print(f"   {key}: {value}")

print("\n8. Checking incremental support...")
if connector.supports_incremental():
    print(f"   ✅ Incremental reads supported")
    print(f"   Watermark column: {connector.get_watermark_column()}")
else:
    print("   ℹ️  Incremental reads not supported")

print("\n9. Saving to Delta Lake (if data was retrieved)...")
try:
    # This would save to Delta Lake in a real Databricks environment
    output_path = "/tmp/maximo_work_orders"
    # df.write.format("delta").mode("overwrite").save(output_path)
    print(f"   ℹ️  Would save to: {output_path}")
    print("   (Commented out for example)")
except Exception as e:
    print(f"   ℹ️  Save skipped: {e}")

spark.stop()

print("\n" + "=" * 80)
print("LAKEFLOW CONNECT EXAMPLE COMPLETE")
print("=" * 80)

print("""
NEXT STEPS:

1. Use with Spark Declarative Pipeline:
   - Configure pipeline-spec/maximo_ingestion.json
   - Run: spark-submit pipeline/run_pipeline.py --spec maximo_ingestion.json

2. Use in Databricks:
   - Upload to Databricks workspace
   - Create notebook: %run /path/to/lakeflow_maximo_example
   - Schedule with Databricks Jobs

3. Use with environment variables:
   export MAXIMO_URL="https://your-instance.com"
   export MAXIMO_USERNAME="user"
   export MAXIMO_PASSWORD="pass"
""")

