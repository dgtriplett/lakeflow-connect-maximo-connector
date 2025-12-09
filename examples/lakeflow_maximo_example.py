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

# Connection options (set once per connector instance)
connection_options = {
    "url": os.getenv("MAXIMO_URL", "https://your-maximo-instance.com"),
    "username": os.getenv("MAXIMO_USERNAME", "your_username"),
    "password": os.getenv("MAXIMO_PASSWORD", "your_password"),
    "verify_ssl": os.getenv("MAXIMO_VERIFY_SSL", "true"),
    "timeout": "30",
}

# Table options (vary per read operation)
table_options = {
    "objectstructure": "MXWODETAIL",  # Can be any Maximo module
    "status": "INPRG,WAPPR",
    "startdate": "2024-01-01",
    "pagesize": "100",
}

print("\n1. Initializing Maximo Connector...")
print("   Connection options (connection-level):")
print(f"   - URL: {connection_options['url']}")
print(f"   - User: {connection_options['username']}")
print(f"   - SSL Verification: {connection_options['verify_ssl']}")

try:
    connector = MaximoConnector(spark=spark, options=connection_options)
    print(f"   ✅ Connector initialized: {connector.name()}")
except Exception as e:
    print(f"   ❌ Failed to initialize: {e}")
    spark.stop()
    exit(1)

print("\n2. Validating connection options...")
try:
    connector.validate_options()
    print("   ✅ Connection options validated successfully")
except ValueError as e:
    print(f"   ❌ Validation failed: {e}")
    spark.stop()
    exit(1)

print("\n3. Getting schema...")
schema = connector.get_schema()
print(f"   ✅ Schema has {len(schema.fields)} fields")
print(f"   Fields: {', '.join([f.name for f in schema.fields[:10]])}...")

print("\n4. Getting table metadata...")
table_metadata = connector.read_table_metadata(table_options)
print(f"   ✅ Ingestion Type: {table_metadata['ingestion_type']}")
print(f"   ✅ Primary Keys: {table_metadata['primary_keys']}")
print(f"   ✅ Cursor Field: {table_metadata['cursor_field']}")
print(f"   ✅ Object Structure: {table_metadata['object_structure']}")

print("\n5. Reading batch data with table options...")
print("   Table options (table-level filters):")
print(f"   - Object Structure: {table_options['objectstructure']}")
print(f"   - Work Type: {table_options['worktype']}")
print(f"   - Status: {table_options['status']}")
print(f"   - Page Size: {table_options['pagesize']}")

try:
    df = connector.read_batch(table_options)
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

print("\n8. Reading different tables with same connection...")
print("   Example: Read PM work orders instead of OUTAGE")

pm_table_options = {
    "objectstructure": "MXWODETAIL",
    "worktype": "PM",
    "status": "COMP",
    "startdate": "2024-01-01",
    "pagesize": "50",
}

try:
    pm_metadata = connector.read_table_metadata(pm_table_options)
    print(f"   ✅ PM Work Orders - Ingestion Type: {pm_metadata['ingestion_type']}")
    # pm_df = connector.read_batch(pm_table_options)
    print("   ℹ️  (Read commented out for example)")
except Exception as e:
    print(f"   ℹ️  Skipped: {e}")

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

