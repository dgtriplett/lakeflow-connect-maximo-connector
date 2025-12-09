"""
IBM Maximo LakeFlow Connect - Multi-Module Examples.

This example demonstrates how to use the Maximo connector to ingest data
from multiple Maximo modules (beyond just work orders).

Supported modules include:
- Work Orders (MXWODETAIL, MXWO)
- Assets (MXASSET)
- Service Requests (MXSR)
- Purchase Orders (MXPO)
- Locations (MXLOCATION)
- Inventory (MXINVENTORY)
- Labor (MXLABOR)
- Work Order Tracking (MXWOTRACK)
- Item Master (MXITEM)
- Purchase Requisitions (MXPR)
- Any custom object structure (using dynamic schema discovery)
"""

from pyspark.sql import SparkSession
from sources.maximo import MaximoConnector, PREDEFINED_SCHEMAS
import os

# Initialize Spark session
spark = SparkSession.builder \
    .appName("maximo-multi-module-example") \
    .master("local[*]") \
    .getOrCreate()

# Connection configuration (shared across all modules)
connection_options = {
    "url": os.getenv("MAXIMO_URL", "https://maximo.company.com"),
    "username": os.getenv("MAXIMO_USERNAME"),
    "password": os.getenv("MAXIMO_PASSWORD"),
    "verify_ssl": "true",
}

# Initialize connector
connector = MaximoConnector(spark=spark, options=connection_options)
connector.validate_options()

print("=" * 80)
print("IBM MAXIMO MULTI-MODULE CONNECTOR EXAMPLES")
print("=" * 80)

# Show available predefined schemas
print("\n✅ Available Predefined Schemas:")
for module_name in PREDEFINED_SCHEMAS.keys():
    print(f"  - {module_name}")

# ============================================================================
# EXAMPLE 1: Work Orders (Original use case)
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 1: Work Orders (MXWODETAIL)")
print("=" * 80)

workorder_options = {
    "objectstructure": "MXWODETAIL",
    "status": "INPRG,WAPPR",
    "startdate": "2024-01-01",
    "enddate": "2024-12-31",
}

print(f"\nFetching work orders with status: {workorder_options['status']}")
wo_df = connector.read_batch(workorder_options)
print(f"Records fetched: {wo_df.count()}")
wo_df.select("wonum", "description", "status", "priority", "reportdate").show(5, truncate=False)

# Check metadata
wo_metadata = connector.read_table_metadata(workorder_options)
print(f"Primary keys: {wo_metadata['primary_keys']}")
print(f"Cursor field: {wo_metadata['cursor_field']}")

# ============================================================================
# EXAMPLE 2: Assets (MXASSET)
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 2: Assets (MXASSET)")
print("=" * 80)

asset_options = {
    "objectstructure": "MXASSET",
    "status": "OPERATING,ACTIVE",
    "fields": "assetnum,description,location,status,assettype,manufacturer,model,installdate",
}

print(f"\nFetching assets with status: {asset_options['status']}")
asset_df = connector.read_batch(asset_options)
print(f"Records fetched: {asset_df.count()}")
asset_df.select("assetnum", "description", "location", "assettype", "manufacturer").show(5, truncate=False)

# Check metadata
asset_metadata = connector.read_table_metadata(asset_options)
print(f"Primary keys: {asset_metadata['primary_keys']}")
print(f"Cursor field: {asset_metadata['cursor_field']}")

# ============================================================================
# EXAMPLE 3: Service Requests (MXSR)
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 3: Service Requests (MXSR)")
print("=" * 80)

sr_options = {
    "objectstructure": "MXSR",
    "status": "NEW,QUEUED,RESOLVED",
    "startdate": "2024-01-01",
}

print(f"\nFetching service requests with status: {sr_options['status']}")
sr_df = connector.read_batch(sr_options)
print(f"Records fetched: {sr_df.count()}")
sr_df.select("ticketid", "description", "status", "reportedby", "reportdate").show(5, truncate=False)

# Check metadata
sr_metadata = connector.read_table_metadata(sr_options)
print(f"Primary keys: {sr_metadata['primary_keys']}")
print(f"Cursor field: {sr_metadata['cursor_field']}")

# ============================================================================
# EXAMPLE 4: Purchase Orders (MXPO)
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 4: Purchase Orders (MXPO)")
print("=" * 80)

po_options = {
    "objectstructure": "MXPO",
    "status": "APPR,WAPPR",
    "startdate": "2024-01-01",
    "fields": "ponum,description,status,vendor,orderdate,totalcost",
}

print(f"\nFetching purchase orders with status: {po_options['status']}")
po_df = connector.read_batch(po_options)
print(f"Records fetched: {po_df.count()}")
po_df.select("ponum", "description", "vendor", "orderdate", "totalcost").show(5, truncate=False)

# ============================================================================
# EXAMPLE 5: Locations (MXLOCATION)
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 5: Locations (MXLOCATION)")
print("=" * 80)

location_options = {
    "objectstructure": "MXLOCATION",
    "status": "OPERATING",
    "fields": "location,description,type,siteid,parent",
}

print(f"\nFetching active locations")
location_df = connector.read_batch(location_options)
print(f"Records fetched: {location_df.count()}")
location_df.select("location", "description", "type", "siteid").show(5, truncate=False)

# ============================================================================
# EXAMPLE 6: Inventory (MXINVENTORY)
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 6: Inventory (MXINVENTORY)")
print("=" * 80)

inventory_options = {
    "objectstructure": "MXINVENTORY",
    "filter": "curbal < minlevel",  # Low stock items
    "fields": "itemnum,location,curbal,minlevel,maxlevel,reorder",
}

print("\nFetching inventory items below minimum level")
inventory_df = connector.read_batch(inventory_options)
print(f"Records fetched: {inventory_df.count()}")
inventory_df.select("itemnum", "location", "curbal", "minlevel", "reorder").show(5, truncate=False)

# ============================================================================
# EXAMPLE 7: Labor (MXLABOR)
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 7: Labor (MXLABOR)")
print("=" * 80)

labor_options = {
    "objectstructure": "MXLABOR",
    "status": "ACTIVE",
    "fields": "laborcode,personid,displayname,defaultcraft,rate,overtime",
}

print("\nFetching active labor records")
labor_df = connector.read_batch(labor_options)
print(f"Records fetched: {labor_df.count()}")
labor_df.select("laborcode", "displayname", "defaultcraft", "rate").show(5, truncate=False)

# ============================================================================
# EXAMPLE 8: Work Order Tracking (MXWOTRACK)
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 8: Work Order Tracking (MXWOTRACK)")
print("=" * 80)

wotrack_options = {
    "objectstructure": "MXWOTRACK",
    "startdate": "2024-01-01",
    "fields": "wonum,status,statusdate,memo,changeby",
}

print("\nFetching work order status history")
wotrack_df = connector.read_batch(wotrack_options)
print(f"Records fetched: {wotrack_df.count()}")
wotrack_df.select("wonum", "status", "statusdate", "changeby").show(5, truncate=False)

# ============================================================================
# EXAMPLE 9: Items (MXITEM)
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 9: Item Master (MXITEM)")
print("=" * 80)

item_options = {
    "objectstructure": "MXITEM",
    "status": "ACTIVE",
    "fields": "itemnum,description,itemtype,rotating,avgcost,stdcost,commodity",
}

print("\nFetching active items")
item_df = connector.read_batch(item_options)
print(f"Records fetched: {item_df.count()}")
item_df.select("itemnum", "description", "itemtype", "avgcost", "stdcost").show(5, truncate=False)

# ============================================================================
# EXAMPLE 10: Custom Object Structure with Dynamic Schema
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 10: Custom Object Structure (Dynamic Schema Discovery)")
print("=" * 80)

# Example: Using a custom object structure not in predefined list
custom_options = {
    "objectstructure": "MXPERSON",  # Custom or less common module
    "schema_mode": "dynamic",  # Force dynamic schema discovery
    "fields": "personid,displayname,primaryemail,primaryphone,status",
}

print("\nFetching from custom object structure with dynamic schema")
try:
    custom_df = connector.read_batch(custom_options)
    print(f"Records fetched: {custom_df.count()}")
    print("\nInferred Schema:")
    custom_df.printSchema()
    custom_df.show(5, truncate=False)
except Exception as e:
    print(f"⚠️ Note: {e}")
    print("This example requires the MXPERSON object structure to exist in your Maximo instance.")

# ============================================================================
# EXAMPLE 11: Cross-Module Analytics
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 11: Cross-Module Analytics")
print("=" * 80)

print("\nAnalyzing work orders by asset type...")

# Join work orders with assets
wo_asset_df = wo_df.join(asset_df, wo_df.assetnum == asset_df.assetnum, "left")

# Analyze by asset type
print("\nWork Orders by Asset Type:")
wo_asset_df.groupBy("assettype").count().orderBy("count", ascending=False).show()

# Analyze costs by location
print("\nLabor Costs by Location:")
wo_df.groupBy("location").agg(
    {"actlabcost": "sum", "actmatcost": "sum"}
).withColumnRenamed("sum(actlabcost)", "total_labor").withColumnRenamed("sum(actmatcost)", "total_material").show()

# ============================================================================
# EXAMPLE 12: Saving to Delta Lake
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 12: Saving Multiple Modules to Delta Lake")
print("=" * 80)

base_path = "/tmp/maximo_data"

# Save each module to its own Delta table
modules = [
    ("work_orders", wo_df),
    ("assets", asset_df),
    ("service_requests", sr_df),
    ("purchase_orders", po_df),
    ("locations", location_df),
]

for module_name, df in modules:
    output_path = f"{base_path}/{module_name}"
    print(f"\n💾 Saving {module_name} to {output_path}")
    
    df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(output_path)
    
    print(f"✅ Saved {df.count()} records")

# ============================================================================
# EXAMPLE 13: Incremental Loading with Different Modules
# ============================================================================
print("\n" + "=" * 80)
print("EXAMPLE 13: Incremental Loading")
print("=" * 80)

print("\nIncremental loading strategy for different modules:")

for module_name in ["MXWODETAIL", "MXASSET", "MXSR", "MXPO", "MXLOCATION"]:
    table_opts = {"objectstructure": module_name}
    metadata = connector.read_table_metadata(table_opts)
    watermark_col = connector.get_watermark_column(table_opts)
    
    print(f"\n{module_name}:")
    print(f"  Primary Keys: {metadata['primary_keys']}")
    print(f"  Cursor Field: {metadata['cursor_field']}")
    print(f"  Watermark Column: {watermark_col}")
    print(f"  Strategy: Filter by {watermark_col} >= last_run_date")

# ============================================================================
# Summary
# ============================================================================
print("\n" + "=" * 80)
print("SUMMARY")
print("=" * 80)

print(f"""
✅ Successfully demonstrated multi-module connectivity

Modules ingested:
  1. Work Orders (MXWODETAIL) - {wo_df.count()} records
  2. Assets (MXASSET) - {asset_df.count()} records
  3. Service Requests (MXSR) - {sr_df.count()} records
  4. Purchase Orders (MXPO) - {po_df.count()} records
  5. Locations (MXLOCATION) - {location_df.count()} records
  6. Inventory (MXINVENTORY) - {inventory_df.count()} records
  7. Labor (MXLABOR) - {labor_df.count()} records
  8. Work Order Tracking (MXWOTRACK) - {wotrack_df.count()} records
  9. Item Master (MXITEM) - {item_df.count()} records

Capabilities:
  ✓ Predefined schemas for common modules
  ✓ Dynamic schema discovery for custom modules
  ✓ Module-specific filtering and incremental loading
  ✓ Cross-module joins and analytics
  ✓ Delta Lake integration

Next Steps:
  - Schedule incremental loads using Databricks workflows
  - Build unified data models across modules
  - Create dashboards using the ingested data
  - Implement CDC (Change Data Capture) using watermark columns
""")

# Stop Spark session
spark.stop()

