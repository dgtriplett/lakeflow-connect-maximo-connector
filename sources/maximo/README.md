# IBM Maximo Connector

Connect to IBM Maximo to ingest work order data for utility operations, outage restoration, and maintenance tracking into Databricks.

## Overview

The Maximo connector enables seamless data ingestion from IBM Maximo Asset Management into Databricks using the LakeFlow Connect framework. It supports both cloud and on-premise installations, with robust filtering capabilities designed for utility company workflows.

## Features

- ✅ **Work Order Ingestion** - Full MXWODETAIL object structure (37 fields)
- ✅ **Incremental Loading** - Watermark-based on `reportdate` field
- ✅ **Flexible Filtering** - Filter by worktype, status, priority, date ranges
- ✅ **Cloud & On-Premise** - Works with both Maximo SaaS and self-hosted
- ✅ **SSL Support** - Handle self-signed certificates and custom CAs
- ✅ **Multiple Auth Methods** - Basic authentication or API key
- ✅ **High Performance** - Configurable page sizes up to 1000 records

## Prerequisites

- **IBM Maximo:** Version 7.6+ with REST API enabled
- **Access:** Valid credentials (username/password or API key)
- **Network:** HTTP/HTTPS access to Maximo instance
- **Databricks:** DBR 15.4 LTS+ or Apache Spark 4.0+

## Configuration

### Connection Parameters (Required)

These parameters are set once when initializing the connector.

| Parameter | Type | Required | Description | Example |
|-----------|------|----------|-------------|---------|
| `url` | String | Yes | Maximo instance base URL | `https://maximo.company.com` |
| `username` | String | Yes* | Username for authentication | `admin` |
| `password` | String | Yes* | Password for authentication | `your_password` |
| `apikey` | String | Yes* | API key (alternative to username/password) | `abc123xyz789` |

*Either `username`+`password` OR `apikey` is required

### Connection Parameters (Optional)

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `verify_ssl` | String | `true` | Verify SSL certificates (`true`/`false`) |
| `ssl_cert` | String | - | Path to custom CA certificate |
| `api_path` | String | `maximo/oslc/os` | Custom API path for different versions |
| `timeout` | String | `30` | Request timeout in seconds |

### Table Options

These parameters can be specified per table read operation.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `objectstructure` | String | `MXWODETAIL` | Maximo object structure name |
| `worktype` | String | - | Filter by work type (e.g., `OUTAGE`) |
| `status` | String | - | Filter by status (comma-separated, e.g., `INPRG,WAPPR`) |
| `priority` | String | - | Filter by priority (comma-separated, e.g., `1,2`) |
| `startdate` | String | - | Start date filter (`YYYY-MM-DD`) |
| `enddate` | String | - | End date filter (`YYYY-MM-DD`) |
| `filter` | String | - | Custom OSLC WHERE clause |
| `fields` | String | All fields | Comma-separated field list to retrieve |
| `pagesize` | String | `1000` | Records per API request (1-1000) |

## Usage Examples

### Basic Usage

```python
from pyspark.sql import SparkSession
from sources.maximo import MaximoConnector

spark = SparkSession.builder.appName("maximo").getOrCreate()

# Connection configuration
connection_options = {
    "url": "https://maximo.company.com",
    "username": "admin",
    "password": "your_password"
}

# Initialize connector
connector = MaximoConnector(spark=spark, options=connection_options)
connector.validate_options()

# Read all work orders
df = connector.read_batch()
df.show()
```

### Outage Restoration Monitoring

```python
# Connection options (set once)
connection_options = {
    "url": "https://maximo.company.com",
    "username": "admin",
    "password": "password"
}

# Table options (filters for active outages)
table_options = {
    "worktype": "OUTAGE",
    "status": "INPRG,WAPPR",
    "priority": "1,2"
}

connector = MaximoConnector(spark, connection_options)
df = connector.read_batch(table_options)

# Analyze active outages
df.groupBy("priority", "status").count().show()
```

### Preventive Maintenance Analysis

```python
# Filter completed PM work orders
table_options = {
    "worktype": "PM",
    "status": "COMP",
    "startdate": "2024-01-01",
    "enddate": "2024-12-31"
}

df = connector.read_batch(table_options)
df.groupBy("assetnum").count().orderBy("count", ascending=False).show(10)
```

### Incremental Ingestion

```python
# Check incremental support
print(f"Supports incremental: {connector.supports_incremental()}")
print(f"Watermark column: {connector.get_watermark_column()}")

# Get table metadata
metadata = connector.read_table_metadata()
print(f"Ingestion type: {metadata['ingestion_type']}")
print(f"Primary keys: {metadata['primary_keys']}")
print(f"Cursor field: {metadata['cursor_field']}")

# Incremental read with watermark
table_options = {
    "startdate": "2024-12-01",  # Only fetch recent records
    "fields": "wonum,description,status,reportdate,priority"
}

df = connector.read_batch(table_options)

# Save to Delta with merge
df.write.format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .save("/path/to/work_orders")
```

### Custom OSLC Filters

```python
# Complex custom filter
table_options = {
    "filter": "(worktype='OUTAGE' or worktype='EM') and priority<=2 and (actlabcost + actmatcost) > 5000"
}

df = connector.read_batch(table_options)
```

### On-Premise with Self-Signed Certificate

```python
# Development/Testing (disable SSL verification)
connection_options = {
    "url": "https://on-prem-maximo.local",
    "username": "admin",
    "password": "password",
    "verify_ssl": "false"  # ⚠️ Use only for dev/test!
}

# Production (with custom CA certificate)
connection_options = {
    "url": "https://on-prem-maximo.company.com",
    "username": "admin",
    "password": "password",
    "ssl_cert": "/etc/ssl/certs/company-ca-bundle.crt"
}

connector = MaximoConnector(spark, connection_options)
df = connector.read_batch()
```

### Using Environment Variables

```python
import os

connection_options = {
    "url": os.getenv("MAXIMO_URL"),
    "username": os.getenv("MAXIMO_USERNAME"),
    "password": os.getenv("MAXIMO_PASSWORD")
}

connector = MaximoConnector(spark, connection_options)
```

## Schema

The connector returns 37 fields:

**Core Work Order Fields:**
- `wonum` (String) - Work order number (Primary Key)
- `description` (String) - Work order description
- `status` (String) - Current status
- `worktype` (String) - Work type code
- `priority` (Integer) - Priority level

**Dates:**
- `reportdate` (Timestamp) - Report date (Watermark field)
- `statusdate` (Timestamp) - Status change date
- `actstart`, `actfinish` (Timestamp) - Actual start/finish
- `schedstart`, `schedfinish` (Timestamp) - Scheduled start/finish

**Resources:**
- `supervisor` (String) - Supervisor ID
- `crew` (String) - Crew ID
- `vendor` (String) - Vendor name
- `lead` (String) - Lead/foreman ID

**Costs:**
- `actlabcost`, `estlabcost` (Double) - Labor costs
- `actmatcost`, `estmatcost` (Double) - Material costs
- `acttoolcost` (Double) - Tool costs
- `actservcost` (Double) - Service costs
- `actlabhrs` (Double) - Labor hours

**Asset & Location:**
- `assetnum` (String) - Asset number
- `location` (String) - Location code
- `siteid` (String) - Site ID
- `orgid` (String) - Organization ID

**Other:**
- `failurecode`, `problemcode` (String) - Classification codes
- `glaccount` (String) - GL account
- `workorderid` (Long) - Numeric ID
- `historyflag`, `istask` (Boolean) - Flags

See [maximo_api_doc.md](maximo_api_doc.md) for complete field descriptions.

## Common Use Cases

### 1. Real-Time Outage Dashboard

Track active power outages for restoration teams:

```python
table_options = {
    "worktype": "OUTAGE",
    "status": "INPRG,WAPPR,WSCH",
    "fields": "wonum,description,status,priority,location,crew,reportdate"
}

df = connector.read_batch(table_options)
```

### 2. Preventive Maintenance Compliance

Analyze completed PM work orders:

```python
table_options = {
    "worktype": "PM",
    "status": "COMP",
    "startdate": "2024-01-01",
    "enddate": "2024-12-31"
}

df = connector.read_batch(table_options)
df.groupBy("assetnum").count().show()
```

### 3. Emergency Response Tracking

Monitor high-priority emergency work:

```python
table_options = {
    "worktype": "EM",
    "priority": "1,2",
    "status": "INPRG,WAPPR"
}

df = connector.read_batch(table_options)
```

### 4. Cost Analysis

Analyze maintenance spending across work types:

```python
df = connector.read_batch()

from pyspark.sql.functions import sum, avg, col

df.groupBy("worktype").agg(
    sum(col("actlabcost") + col("actmatcost")).alias("total_cost"),
    avg("actlabhrs").alias("avg_hours")
).show()
```

### 5. Delta Lake Integration

```python
# Read with incremental strategy
metadata = connector.read_table_metadata()
print(f"Primary key: {metadata['primary_keys']}")  # ['wonum']
print(f"Cursor field: {metadata['cursor_field']}")  # 'reportdate'

# Initial load
df = connector.read_batch()
df.write.format("delta").mode("overwrite").save("/mnt/work_orders")

# Subsequent loads (incremental)
table_options = {"startdate": "2024-12-01"}  # Last run date
df = connector.read_batch(table_options)
df.write.format("delta").mode("append").save("/mnt/work_orders")

# Deduplicate by primary key
from delta.tables import DeltaTable

delta_table = DeltaTable.forPath(spark, "/mnt/work_orders")
delta_table.alias("target").merge(
    df.alias("source"),
    "target.wonum = source.wonum"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
```

## Troubleshooting

### SSL Certificate Errors

**Problem:** `SSL: CERTIFICATE_VERIFY_FAILED`

**Solutions:**
```python
# Option 1: Disable verification (dev/test only!)
connection_options = {..., "verify_ssl": "false"}

# Option 2: Provide CA certificate (production)
connection_options = {..., "ssl_cert": "/path/to/ca-bundle.crt"}
```

### No Data Returned

**Problem:** Empty DataFrame

**Check:**
1. OSLC WHERE syntax is correct (case-sensitive)
2. Work type and status values exist in Maximo
3. Date format is YYYY-MM-DD
4. User has permission to view work orders

**Debug:**
```python
# Try without filters first
df = connector.read_batch()
print(f"Total records: {df.count()}")

# Check available values
df.select("worktype").distinct().show()
df.select("status").distinct().show()
```

### Authentication Failures

**Problem:** `401 Unauthorized`

**Check:**
1. Username/password are correct
2. User account is active in Maximo
3. User has appropriate permissions
4. For API key: key is valid and active

### Timeout Errors

**Problem:** Request timeout

**Solution:**
```python
# Increase timeout
connection_options = {..., "timeout": "120"}

# Use smaller page size
table_options = {"pagesize": "500"}
```

### Connection Refused

**Problem:** Cannot reach Maximo

**Check:**
1. URL is correct and accessible
2. Firewall/network allows HTTPS traffic
3. VPN connection is active (if required)
4. Maximo service is running

## Performance Tips

### 1. Use Field Selection

Only fetch fields you need:
```python
table_options = {
    "fields": "wonum,description,status,priority,reportdate"
}
```

### 2. Apply Filters

Reduce dataset size with filters:
```python
table_options = {
    "worktype": "OUTAGE",
    "status": "INPRG",
    "startdate": "2024-12-01"
}
```

### 3. Optimize Page Size

- **Small datasets (<10K records):** `pagesize=500`
- **Large datasets (>10K records):** `pagesize=1000`
- **Slow networks:** `pagesize=250-500`

### 4. Parallel Processing

For very large datasets, partition by date ranges:
```python
date_ranges = [
    ("2024-01-01", "2024-03-31"),
    ("2024-04-01", "2024-06-30"),
    ("2024-07-01", "2024-09-30"),
    ("2024-10-01", "2024-12-31")
]

dfs = []
for start, end in date_ranges:
    df = connector.read_batch({"startdate": start, "enddate": end})
    dfs.append(df)

combined_df = dfs[0]
for df in dfs[1:]:
    combined_df = combined_df.union(df)
```

## Work Order Types

Common work order types for utility companies:

| Code | Description | Use Case |
|------|-------------|----------|
| `OUTAGE` | Power outage restoration | Emergency response |
| `PM` | Preventive maintenance | Scheduled maintenance |
| `EM` | Emergency work | High-priority issues |
| `CM` | Corrective maintenance | Repair work |
| `INSP` | Inspections | Equipment inspections |
| `PROJ` | Project work | Capital projects |
| `CAP` | Capital improvements | Infrastructure upgrades |

## Work Order Statuses

Common status values:

| Status | Description | Active |
|--------|-------------|--------|
| `INPRG` | In Progress | Yes |
| `WAPPR` | Waiting Approval | Yes |
| `APPR` | Approved | Yes |
| `WSCH` | Waiting to be Scheduled | Yes |
| `COMP` | Completed | No |
| `CLOSE` | Closed | No |
| `CAN` | Canceled | No |

## Security Best Practices

### 1. Never Hardcode Credentials

❌ **Bad:**
```python
options = {"username": "admin", "password": "password123"}
```

✅ **Good:**
```python
import os
options = {
    "username": os.getenv("MAXIMO_USERNAME"),
    "password": os.getenv("MAXIMO_PASSWORD")
}
```

### 2. Use Databricks Secrets

In Databricks notebooks:
```python
connection_options = {
    "url": dbutils.secrets.get(scope="maximo", key="url"),
    "username": dbutils.secrets.get(scope="maximo", key="username"),
    "password": dbutils.secrets.get(scope="maximo", key="password")
}
```

### 3. SSL Verification

- **Development:** `verify_ssl=false` is acceptable for testing
- **Production:** Always use `verify_ssl=true` or provide `ssl_cert`

### 4. Least Privilege

Use service accounts with read-only permissions:
- Grant access only to required object structures
- No write/update permissions needed
- Regular password rotation

## Advanced Features

### Metadata Inspection

```python
# Get connector metadata
metadata = connector.get_metadata()
print(f"Source: {metadata['source_name']}")
print(f"Version: {metadata['version']}")
print(f"Supports cloud: {metadata['supports_cloud']}")
print(f"Supports on-premise: {metadata['supports_on_premise']}")

# Get table metadata
table_meta = connector.read_table_metadata()
print(f"Ingestion type: {table_meta['ingestion_type']}")  # "incremental"
print(f"Primary keys: {table_meta['primary_keys']}")      # ["wonum"]
print(f"Cursor field: {table_meta['cursor_field']}")      # "reportdate"
```

### Multiple Object Structures

Read from different object structures:

```python
# Work Orders
wo_df = connector.read_batch({"objectstructure": "MXWODETAIL"})

# Assets (requires appropriate schema)
# asset_df = connector.read_batch({"objectstructure": "MXASSET"})

# Service Requests
# sr_df = connector.read_batch({"objectstructure": "MXSR"})
```

**Note:** Different object structures have different schemas. The current connector is optimized for MXWODETAIL.

## API Reference

See [maximo_api_doc.md](maximo_api_doc.md) for complete API documentation including:
- Detailed endpoint specifications
- Full field descriptions
- OSLC query syntax
- Response formats
- Error codes

## Support

### Common Issues

1. **Empty results** → Check filters and permissions
2. **SSL errors** → Use verify_ssl or ssl_cert options
3. **Timeout** → Increase timeout or reduce pagesize
4. **Auth failure** → Verify credentials and user permissions

### Getting Help

- **Issues:** https://github.com/drew-triplett_data/lakeflow-connect-maximo/issues
- **Documentation:** https://drew-triplett_data.github.io/lakeflow-connect-maximo
- **LakeFlow Community:** https://github.com/yyoli-db/lakeflow-community-connectors

## References

- [IBM Maximo REST API](https://www.ibm.com/docs/en/mam/7.6.1?topic=apis-maximo-rest-api)
- [OSLC Query Syntax](https://www.ibm.com/docs/en/mam/7.6.1?topic=oslc-querying-objects)
- [LakeFlow Community Connectors](https://github.com/yyoli-db/lakeflow-community-connectors)

---

**Version:** 0.2.0  
**Last Updated:** 2025-12-09  
**License:** Apache 2.0
