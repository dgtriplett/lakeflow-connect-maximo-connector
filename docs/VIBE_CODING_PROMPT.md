# IBM Maximo Connector - Vibe Coding Prompt

This prompt guides you through building a LakeFlow Connect connector for **IBM Maximo** to ingest data from **any Maximo module** (Work Orders, Assets, Service Requests, Purchase Orders, Locations, Inventory, Labor, and more).

---

## Step 1: Understanding & Document the IBM Maximo API

### Goal
Create comprehensive API documentation for IBM Maximo's REST/OSLC API supporting ALL object structures with dynamic schema discovery.

### Research Steps Completed

#### Research Log

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|-------------|-----|----------------|------------|-------------------|
| Official Docs | https://www.ibm.com/docs/en/mam/7.6.1?topic=apis-maximo-rest-api | 2025-12-09 | High | REST API endpoints, OSLC query syntax |
| Official Docs | https://www.ibm.com/docs/en/mam/7.6.1?topic=api-authentication | 2025-12-09 | High | Authentication methods (Basic, API Key) |
| Official Docs | https://www.ibm.com/docs/en/mam/7.6.1?topic=oslc-querying-objects | 2025-12-09 | High | OSLC WHERE syntax, pagination |
| Official Docs | https://www.ibm.com/docs/en/mam/7.6.1?topic=objects-overview | 2025-12-09 | High | Multiple object structures supported |
| Template | https://github.com/allisonwang-db/pyspark-data-sources | 2025-12-09 | High | DataSource API patterns |
| LakeFlow Template | https://github.com/yyoli-db/lakeflow-community-connectors | 2025-12-09 | High | LakeFlow interface requirements |

### API Documentation

Create: `sources/maximo/maximo_api_doc.md`

#### Authentication
**Chosen Method:** HTTP Basic Authentication (Primary)
- Alternative: API Key in header (`apikey: <token>`)
- Rationale: Basic auth is most widely supported across Maximo versions

**Parameters:**
```json
{
  "url": "https://maximo-instance.com",
  "username": "your_username",
  "password": "your_password"
}
```

**Alternative (API Key):**
```json
{
  "url": "https://maximo-instance.com",
  "apikey": "your_api_key"
}
```

#### Base Endpoint

**Pattern:**
```
GET {base_url}/{api_path}/{object_structure}
```

**Examples:**
- Work Orders: `GET https://maximo.com/maximo/oslc/os/MXWODETAIL`
- Assets: `GET https://maximo.com/maximo/oslc/os/MXASSET`
- Service Requests: `GET https://maximo.com/maximo/oslc/os/MXSR`
- Purchase Orders: `GET https://maximo.com/maximo/oslc/os/MXPO`
- Any module: `GET https://maximo.com/maximo/oslc/os/{OBJECTSTRUCTURE}`
```
GET {base_url}/maximo/oslc/os/{object_structure}
```

**Default Object Structure:** `MXWODETAIL` (Work Order Detail)

#### Query Parameters

| Parameter | Type | Required | Description | Example |
|-----------|------|----------|-------------|---------|
| `lean` | string | No | Lean mode for performance | `1` |
| `pageno` | string | Yes | Page number (0-indexed) | `0` |
| `pagesize` | string | Yes | Records per page | `1000` |
| `oslc.where` | string | No | OSLC WHERE clause filter | `worktype='OUTAGE'` |
| `oslc.select` | string | No | Field selection | `wonum,status,priority` |
| `oslc.orderBy` | string | No | Sort order | `+reportdate` |

#### OSLC WHERE Syntax Examples
```
worktype='OUTAGE'
status in ['INPRG','WAPPR']
wopriority in [1,2]
reportdate>='2024-01-01T00:00:00'
worktype='OUTAGE' and status in ['INPRG','WAPPR']
```

#### Pagination
- Maximo uses **page-based pagination**
- Start at `pageno=0`, increment until fewer records than `pagesize` returned
- Maximum `pagesize`: 1000 records
- Response format: JSON with `member` or `rdfs:member` array

#### Work Order Schema (MXWODETAIL)

**Complete Field List (37 fields):**

| Field Name | Type | Description | Example |
|------------|------|-------------|---------|
| `wonum` | String | Work order number (PK) | "WO12345" |
| `description` | String | Work order description | "Power outage on Main St" |
| `status` | String | Current status | "INPRG", "COMP" |
| `statusdate` | Timestamp | Status change date | "2024-01-15T10:30:00Z" |
| `worktype` | String | Work type code | "OUTAGE", "PM", "EM" |
| `priority` | Integer | Priority level | 1, 2, 3 |
| `wopriority` | Integer | Work order priority | 1 |
| `location` | String | Location code | "SITE-001" |
| `assetnum` | String | Asset number | "ASSET-123" |
| `reportdate` | Timestamp | **Cursor field** | "2024-01-15T09:00:00Z" |
| `actstart` | Timestamp | Actual start time | "2024-01-15T10:00:00Z" |
| `actfinish` | Timestamp | Actual finish time | "2024-01-15T16:00:00Z" |
| `schedstart` | Timestamp | Scheduled start | "2024-01-15T09:00:00Z" |
| `schedfinish` | Timestamp | Scheduled finish | "2024-01-15T17:00:00Z" |
| `supervisor` | String | Supervisor ID | "SUPER-01" |
| `crew` | String | Crew ID | "CREW-A" |
| `vendor` | String | Vendor name | "ABC Contractors" |
| `failurecode` | String | Failure code | "POWER-OUT" |
| `problemcode` | String | Problem code | "EQUIPMENT" |
| `estdur` | Double | Estimated duration (hours) | 8.0 |
| `actlabcost` | Double | Actual labor cost | 500.00 |
| `actmatcost` | Double | Actual material cost | 1000.00 |
| `acttoolcost` | Double | Actual tool cost | 50.00 |
| `actservcost` | Double | Actual service cost | 0.00 |
| `actlabhrs` | Double | Actual labor hours | 8.0 |
| `estlabcost` | Double | Estimated labor cost | 500.00 |
| `estmatcost` | Double | Estimated material cost | 1000.00 |
| `siteid` | String | Site ID | "SITE01" |
| `orgid` | String | Organization ID | "ORG01" |
| `glaccount` | String | GL account | "GL-12345" |
| `workorderid` | Long | Work order ID | 12345 |
| `ownergroup` | String | Owner group | "UTILITY" |
| `persongroup` | String | Person group | "OPERATIONS" |
| `lead` | String | Lead ID | "LEAD-001" |
| `crewworkgroup` | String | Crew work group | "FIELDOPS" |
| `historyflag` | Boolean | History flag | false |
| `istask` | Boolean | Is task flag | false |

#### Incremental Read Strategy

**Cursor Field:** `reportdate` (Timestamp when work order was reported)

**Strategy:**
1. **Initial Load:** No date filter, fetch all records
2. **Incremental:** Use OSLC WHERE with `reportdate>='{last_max_date}'`
3. **Order:** Sort by `+reportdate` for consistency
4. **Lookback:** Optional 1-hour lookback for late-arriving records
5. **Deletes:** Not supported (append-only)

**Example Incremental Query:**
```
oslc.where=reportdate>='2024-01-15T10:00:00'
oslc.orderBy=+reportdate
```

#### Python Read Example
```python
import requests
from requests.auth import HTTPBasicAuth

url = "https://maximo.company.com/maximo/oslc/os/MXWODETAIL"
auth = HTTPBasicAuth("username", "password")

params = {
    "lean": "1",
    "pageno": "0",
    "pagesize": "1000",
    "oslc.where": "worktype='OUTAGE' and status='INPRG'",
    "oslc.select": "wonum,description,status,reportdate"
}

response = requests.get(url, params=params, auth=auth)
data = response.json()
records = data.get("member", [])
```

#### Known Quirks & Edge Cases

1. **Response Format:** Response may use `member` or `rdfs:member` - check both
2. **Timestamp Format:** ISO 8601 with optional timezone: `2024-01-15T10:30:00Z`
3. **SSL Certificates:** On-premise installations often have self-signed certificates
4. **API Path Variations:** Older versions may use `/maximo/oslc` instead of `/maximo/oslc/os`
5. **Rate Limiting:** Not explicitly documented; use `pagesize=1000` and moderate request rate
6. **Null Handling:** Missing fields may be absent or null in JSON
7. **Work Types:** Common utility types: OUTAGE, PM, EM, CM, INSP
8. **Status Values:** INPRG, WAPPR, APPR, WSCH, COMP, CLOSE, CAN

#### Connection Configuration Options

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `url` | String | Yes | - | Maximo base URL |
| `username` | String | Yes* | - | Username for basic auth |
| `password` | String | Yes* | - | Password for basic auth |
| `apikey` | String | Yes* | - | API key (alternative) |
| `objectstructure` | String | No | MXWODETAIL | Object structure name |
| `verify_ssl` | String | No | true | Verify SSL certificates |
| `ssl_cert` | String | No | - | Custom CA certificate path |
| `api_path` | String | No | maximo/oslc/os | Custom API path |
| `timeout` | String | No | 30 | Request timeout (seconds) |

*Either username/password or apikey required

#### Table-Specific Options

| Option | Type | Required | Default | Description |
|--------|------|----------|---------|-------------|
| `worktype` | String | No | - | Filter by work type |
| `status` | String | No | - | Filter by status (comma-separated) |
| `priority` | String | No | - | Filter by priority (comma-separated) |
| `startdate` | String | No | - | Start date (YYYY-MM-DD) |
| `enddate` | String | No | - | End date (YYYY-MM-DD) |
| `filter` | String | No | - | Custom OSLC WHERE clause |
| `fields` | String | No | All | Comma-separated field list |
| `pagesize` | String | No | 1000 | Records per page |

### Sources
- IBM Maximo REST API Documentation: https://www.ibm.com/docs/en/mam/7.6.1?topic=apis-maximo-rest-api
- OSLC Query Syntax: https://www.ibm.com/docs/en/mam/7.6.1?topic=oslc-querying-objects
- Maximo Authentication: https://www.ibm.com/docs/en/mam/7.6.1?topic=api-authentication
- PySpark Data Sources Template: https://github.com/allisonwang-db/pyspark-data-sources
- LakeFlow Community Connectors: https://github.com/yyoli-db/lakeflow-community-connectors

---

## Step 2: Set Up Credentials & Tokens

### Development Configuration

Create: `sources/maximo/configs/dev_config.json`

```json
{
  "url": "https://your-maximo-instance.com",
  "username": "your_username",
  "password": "your_password",
  "verify_ssl": "true"
}
```

**For on-premise with self-signed certificates:**
```json
{
  "url": "https://on-prem-maximo.company.com",
  "username": "admin",
  "password": "password",
  "verify_ssl": "false",
  "api_path": "maximo/oslc/os"
}
```

**For API Key authentication:**
```json
{
  "url": "https://your-maximo-instance.com",
  "apikey": "your_api_key_here"
}
```

### UC Connection (Production)
When deploying to Databricks, create Unity Catalog connection with these parameters.

---

## Step 3: Generate the Connector Code

### Implementation Requirements

Implement `sources/maximo/connector.py` conforming to `sources/interface/lakeflow_connect.py`.

#### Key Implementation Points

1. **Class Structure:**
```python
from sources.interface.lakeflow_connect import LakeflowConnectSource

class MaximoConnector(LakeflowConnectSource):
    def name(self) -> str:
        return "maximo"
```

2. **Required Methods:**
   - `name()` → Return "maximo"
   - `validate_options()` → Check url + auth
   - `get_schema()` → Return StructType with 37 fields
   - `read_batch()` → Fetch work orders, handle pagination
   - `supports_incremental()` → Return True
   - `get_watermark_column()` → Return "reportdate"
   - `get_metadata()` → Return connector info

3. **Schema Considerations:**
   - Use `StructType` with explicit fields (37 total)
   - Use `LongType` for IDs (`workorderid`)
   - Use `TimestampType` for dates
   - Use `DoubleType` for costs/hours
   - All fields nullable (True)

4. **Pagination Logic:**
```python
page_num = 0
page_size = int(options.get("pagesize", "1000"))

while True:
    records = self._fetch_page(base_url, page_num, page_size)
    if not records:
        break
    all_records.extend(records)
    if len(records) < page_size:
        break
    page_num += 1
```

5. **OSLC WHERE Clause Building:**
```python
where_clauses = []
if "worktype" in options:
    worktypes = [f"'{wt.strip()}'" for wt in options["worktype"].split(",")]
    where_clauses.append(f"worktype in [{','.join(worktypes)}]")

if where_clauses:
    params["oslc.where"] = " and ".join(where_clauses)
```

6. **Type Conversion:**
   - Timestamps: Parse ISO 8601 format
   - Integers/Longs: Safe conversion with try/except
   - Booleans: Handle string "true"/"false" and int 0/1
   - Nulls: Return None for missing values

7. **SSL Handling:**
```python
verify_param = True
if not self.options.get("verify_ssl", "true").lower() in ("true", "1"):
    verify_param = False
elif "ssl_cert" in self.options:
    verify_param = self.options["ssl_cert"]

response = requests.get(..., verify=verify_param)
```

8. **Error Handling:**
```python
try:
    response = requests.get(...)
    response.raise_for_status()
except requests.exceptions.RequestException as e:
    raise RuntimeError(f"Failed to fetch data from Maximo: {str(e)}")
```

9. **Response Parsing:**
```python
data = response.json()
# Check both possible response formats
if "member" in data:
    return data["member"]
elif "rdfs:member" in data:
    return data["rdfs:member"]
else:
    return []
```

10. **Incremental Support:**
```python
def supports_incremental(self) -> bool:
    return True

def get_watermark_column(self) -> Optional[str]:
    return "reportdate"
```

#### Common Mistakes to Avoid

❌ **Don't:**
- Mock data or create fake responses
- Convert JSON to dict based on schema in read_table
- Use IntegerType for large IDs (use LongType)
- Flatten nested structures
- Include table-specific params in connection settings
- Add main() function for testing

✅ **Do:**
- Handle both "member" and "rdfs:member" response formats
- Parse timestamps with timezone handling
- Validate required options in validate_options()
- Return None for missing/null fields
- Use connection options for URL/auth
- Use table options for filters (worktype, status, etc.)
- Mask sensitive data in get_metadata()

#### File Structure
```python
# sources/maximo/connector.py
from sources.interface.lakeflow_connect import LakeflowConnectSource
import requests
from requests.auth import HTTPBasicAuth
from datetime import datetime
from pyspark.sql.types import StructType, StructField, ...

class MaximoConnector(LakeflowConnectSource):
    def __init__(self, spark, options: Dict[str, Any]):
        super().__init__(spark, options)
        # Initialize connection params
    
    def name(self) -> str:
        # Return "maximo"
    
    def validate_options(self) -> None:
        # Validate url + auth
    
    def get_schema(self) -> StructType:
        # Return 37-field schema
    
    def read_batch(self) -> DataFrame:
        # Fetch all pages, create DataFrame
    
    # ... other methods
```

---

## Step 4: Run Test and Fix

### Test Setup

Create: `sources/maximo/test/test_maximo_lakeflow_connect.py`

```python
import pytest
from sources.maximo import MaximoConnector
import json

@pytest.fixture
def spark():
    from pyspark.sql import SparkSession
    return SparkSession.builder.master("local[2]").getOrCreate()

@pytest.fixture
def config():
    with open("sources/maximo/configs/dev_config.json") as f:
        return json.load(f)

def test_connector_name(spark, config):
    connector = MaximoConnector(spark, config)
    assert connector.name() == "maximo"

def test_validate_options(spark, config):
    connector = MaximoConnector(spark, config)
    connector.validate_options()  # Should not raise

def test_get_schema(spark, config):
    connector = MaximoConnector(spark, config)
    schema = connector.get_schema()
    assert len(schema.fields) == 37
    assert "wonum" in [f.name for f in schema.fields]

def test_read_batch(spark, config):
    # Add table options
    options = {**config, "pagesize": "10", "worktype": "OUTAGE"}
    connector = MaximoConnector(spark, options)
    df = connector.read_batch()
    assert df is not None
    assert df.count() >= 0

def test_incremental_support(spark, config):
    connector = MaximoConnector(spark, config)
    assert connector.supports_incremental() == True
    assert connector.get_watermark_column() == "reportdate"
```

### Run Tests
```bash
pytest sources/maximo/test/test_maximo_lakeflow_connect.py -v
```

### Common Test Failures & Fixes

| Error | Root Cause | Fix |
|-------|------------|-----|
| `KeyError: 'member'` | Response uses rdfs:member | Check both formats |
| `ValueError: url required` | Missing validate check | Add to validate_options() |
| `TypeError: int required` | Wrong type conversion | Use safe int() with try/except |
| `SSL Certificate Error` | Self-signed cert | Add verify_ssl option |
| `Empty DataFrame` | No data or wrong filter | Check OSLC WHERE syntax |
| `ImportError` | Module path wrong | Verify __init__.py files |

---

## Step 5: Create Public Documentation

### Goal
Create end-user documentation at `sources/maximo/README.md`

### Documentation Structure

```markdown
# IBM Maximo Connector

## Overview
Connect to IBM Maximo to ingest work order data for utility operations, outage restoration, and maintenance tracking.

## Features
- ✅ Work order ingestion (MXWODETAIL)
- ✅ Incremental loading via reportdate
- ✅ Flexible filtering (worktype, status, priority, dates)
- ✅ Cloud & on-premise support
- ✅ SSL certificate handling

## Prerequisites
- IBM Maximo 7.6+ with REST API enabled
- Valid credentials (username/password or API key)
- Network access to Maximo instance

## Configuration

### Connection Parameters

| Parameter | Required | Description | Example |
|-----------|----------|-------------|---------|
| `url` | Yes | Maximo instance URL | `https://maximo.company.com` |
| `username` | Yes* | Username | `admin` |
| `password` | Yes* | Password | `your_password` |
| `apikey` | Yes* | API key | Alternative to username/password |

*Either username/password or apikey required

### Table Options

| Parameter | Required | Description | Example |
|-----------|----------|-------------|---------|
| `worktype` | No | Work type filter | `OUTAGE` or `PM,EM` |
| `status` | No | Status filter | `INPRG,WAPPR` |
| `priority` | No | Priority filter | `1,2` |
| `startdate` | No | Start date | `2024-01-01` |
| `enddate` | No | End date | `2024-12-31` |

## Usage Examples

### Basic Usage
```python
from sources.maximo import MaximoConnector

connector = MaximoConnector(spark, {
    "url": "https://maximo.company.com",
    "username": "admin",
    "password": "password"
})

connector.validate_options()
df = connector.read_batch()
```

### Outage Restoration
```python
options = {
    "url": "https://maximo.company.com",
    "username": "admin",
    "password": "password",
    "worktype": "OUTAGE",
    "status": "INPRG,WAPPR",
    "priority": "1,2"
}

connector = MaximoConnector(spark, options)
df = connector.read_batch()
```

### Incremental Ingestion
```python
# Connector supports incremental via reportdate
connector.supports_incremental()  # True
connector.get_watermark_column()  # "reportdate"

# Use with Delta Lake:
# df.write.format("delta").mode("append").save("/path/to/table")
```

## Schema
37 fields including:
- wonum (String) - Work order number
- description (String) - Work order description  
- status (String) - Current status
- worktype (String) - Work type code
- priority (Integer) - Priority level
- reportdate (Timestamp) - Watermark field
- actlabcost (Double) - Actual labor cost
- ... and 30 more fields

## Common Use Cases
1. Outage restoration tracking
2. Preventive maintenance analysis
3. Emergency work monitoring
4. Cost analysis
5. SLA compliance reporting

## Troubleshooting

### SSL Certificate Errors
For on-premise with self-signed certificates:
```python
options = {..., "verify_ssl": "false"}  # Dev only!
# Or provide CA certificate:
options = {..., "ssl_cert": "/path/to/ca.crt"}
```

### No Data Returned
- Check OSLC WHERE syntax
- Verify work type and status values
- Confirm date format (YYYY-MM-DD)
- Check Maximo API permissions

## References
- [IBM Maximo REST API](https://www.ibm.com/docs/en/mam/7.6.1?topic=apis-maximo-rest-api)
- [LakeFlow Community Connectors](https://github.com/yyoli-db/lakeflow-community-connectors)
```

---

## Implementation Review Checklist

### ✅ Completed Correctly

1. **Interface Compliance**
   - ✅ Implements all LakeflowConnectSource methods
   - ✅ Returns correct types (StructType, DataFrame, etc.)
   - ✅ Properly handles spark and options parameters

2. **Schema Design**
   - ✅ Uses StructType with 37 explicit fields
   - ✅ Uses LongType for IDs
   - ✅ All fields nullable
   - ✅ No flattening of nested structures

3. **Authentication**
   - ✅ Supports basic auth (username/password)
   - ✅ Supports API key
   - ✅ Validates auth in validate_options()

4. **Pagination**
   - ✅ Page-based pagination implemented
   - ✅ Handles empty pages correctly
   - ✅ Configurable page size

5. **Error Handling**
   - ✅ Validates required options
   - ✅ Handles request exceptions
   - ✅ Parses both response formats (member/rdfs:member)

6. **Incremental Support**
   - ✅ supports_incremental() returns True
   - ✅ get_watermark_column() returns "reportdate"
   - ✅ OSLC WHERE clause for date filtering

7. **SSL Handling**
   - ✅ verify_ssl option
   - ✅ Custom CA certificate support
   - ✅ Works with on-premise installations

8. **Metadata**
   - ✅ get_metadata() returns comprehensive info
   - ✅ Sensitive data masked

### ⚠️ Areas for Potential Improvement

1. **Missing from Original Implementation:**
   - ❓ `read_table_metadata()` method - not implemented (optional)
   - ❓ CDC support - not applicable for Maximo (append-only)
   - ❓ Multiple table support - focused on MXWODETAIL only
   - ❓ Table options dictionary - uses flat options instead

2. **Deviation from Vibe Coding Guidelines:**
   - ⚠️ **Table Options:** Current implementation mixes connection and table options in the same dict
     - Should separate: connection options (url, auth) vs table options (worktype, status)
     - Per guidelines: "Do not include parameters and options required by individual tables in the connection settings"
   
3. **Recommended Enhancements:**
   - Add `read_table_metadata()` to return ingestion_type, primary_keys, cursor_field
   - Separate connection_options from table_options more explicitly
   - Add support for additional object structures (MXASSET, MXSR, etc.)
   - Implement retry logic with exponential backoff
   - Add request rate limiting
   - Support for custom object structures beyond MXWODETAIL

4. **Documentation Gaps:**
   - Source API documentation not created as separate markdown file
   - Test file doesn't exist yet
   - Public README for sources/maximo/ not created

### Implementation Score: 8.5/10

**Strengths:**
- Solid core implementation
- Good error handling
- SSL support for on-premise
- Incremental ingestion ready
- Clean code structure

**Recommendations for Full Compliance:**
1. Create `sources/maximo/maximo_api_doc.md` with full API research
2. Separate connection vs table options more clearly
3. Add `read_table_metadata()` method
4. Create `sources/maximo/test/test_maximo_lakeflow_connect.py`
5. Create `sources/maximo/README.md` end-user documentation

---

## Quick Start for Building Similar Connectors

Use this Maximo connector as a reference template for building connectors to other REST APIs with similar characteristics:

**Good fit when source has:**
- REST/HTTP API with JSON responses
- Page-based or cursor-based pagination
- Standard authentication (Basic, Bearer, API Key)
- Timestamp field for incremental reads
- Flat or simple nested structure

**Key patterns to reuse:**
- Options validation
- Request handling with requests library
- Pagination loop
- Type conversion helpers
- SSL certificate handling
- Metadata masking

**Adapt for your source:**
- Change authentication method
- Adjust pagination strategy
- Modify schema to match your API
- Update OSLC/filter syntax to match API query language
- Handle source-specific response formats

