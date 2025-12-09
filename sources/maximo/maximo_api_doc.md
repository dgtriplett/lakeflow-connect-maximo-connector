# IBM Maximo REST/OSLC API Documentation

**Source:** IBM Maximo  
**API Type:** REST/OSLC  
**Purpose:** Universal Data Access for All Maximo Modules  
**Supported Modules:** Work Orders, Assets, Service Requests, Purchase Orders, Locations, Inventory, Labor, and ALL custom object structures  
**Version:** Maximo 7.6+  
**Last Updated:** 2025-12-09

---

## Research Log

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|-------------|-----|----------------|------------|-------------------|
| Official Docs | https://www.ibm.com/docs/en/mam/7.6.1?topic=apis-maximo-rest-api | 2025-12-09 | High | REST API endpoints, OSLC query syntax, pagination |
| Official Docs | https://www.ibm.com/docs/en/mam/7.6.1?topic=api-authentication | 2025-12-09 | High | Authentication methods (Basic Auth, API Key) |
| Official Docs | https://www.ibm.com/docs/en/mam/7.6.1?topic=oslc-querying-objects | 2025-12-09 | High | OSLC WHERE clause syntax, field selection, ordering |
| Official Docs | https://www.ibm.com/docs/en/mam/7.6.1?topic=objects-work-order | 2025-12-09 | High | Work order object schema and fields |
| Official Docs | https://www.ibm.com/docs/en/mam/7.6.1?topic=objects-asset | 2025-12-09 | High | Asset object schema and fields |
| Official Docs | https://www.ibm.com/docs/en/mam/7.6.1?topic=objects-overview | 2025-12-09 | High | All available object structures |
| Template | https://github.com/yyoli-db/lakeflow-community-connectors | 2025-12-09 | High | LakeFlow interface requirements and patterns |

---

## Supported Maximo Modules

This connector supports **ALL** Maximo object structures through three modes:

### 1. Predefined Schemas (11+ modules)
Pre-configured schemas for common modules with optimized field definitions:
- **MXWODETAIL** - Work Order Detail (37 fields)
- **MXWO** - Work Order (37 fields)
- **MXASSET** - Assets (30 fields)
- **MXSR** - Service Requests (25 fields)
- **MXPO** - Purchase Orders (28 fields)
- **MXLOCATION** - Locations (22 fields)
- **MXINVENTORY** - Inventory (26 fields)
- **MXLABOR** - Labor (20 fields)
- **MXWOTRACK** - Work Order Tracking (15 fields)
- **MXITEM** - Item Master (24 fields)
- **MXPR** - Purchase Requisitions (22 fields)

### 2. Dynamic Schema Discovery
For any object structure not in the predefined list, the connector automatically:
- Fetches a sample record
- Infers data types (String, Integer, Long, Double, Boolean, Timestamp)
- Creates PySpark schema dynamically

### 3. Custom Object Structures
Works with:
- Custom object structures created in Maximo
- Industry-specific modules
- Integration object structures
- Any OSLC-enabled Maximo object

## Authentication

### Chosen Method: HTTP Basic Authentication

**Rationale:** Most widely supported across Maximo versions (7.6, 7.6.1, 8.x), works with both cloud and on-premise installations.

**Required Parameters:**
- `username` (string): Maximo user account
- `password` (string): User password

**Alternative Method: API Key**
- `apikey` (string): API token in header
- **Note:** Less common, availability depends on Maximo configuration

**Authentication Example:**
```python
import requests
from requests.auth import HTTPBasicAuth

# Basic Auth
response = requests.get(
    url,
    auth=HTTPBasicAuth("username", "password"),
    headers={"Content-Type": "application/json"}
)

# API Key
response = requests.get(
    url,
    headers={
        "Content-Type": "application/json",
        "apikey": "your_api_key"
    }
)
```

---

## Base Endpoint

**Pattern:**
```
GET {base_url}/{api_path}/{object_structure}
```

**Default:**
```
GET https://maximo-instance.com/maximo/oslc/os/{OBJECTSTRUCTURE}
```

**Components:**
- `base_url`: Maximo instance URL (e.g., `https://maximo.company.com`)
- `api_path`: API path (default: `maximo/oslc/os`, legacy: `maximo/oslc`)
- `object_structure`: Object structure name (e.g., `MXWODETAIL`, `MXASSET`, `MXSR`)

**Module-Specific Examples:**

| Module | Object Structure | Endpoint Example |
|--------|-----------------|------------------|
| Work Orders | MXWODETAIL | `GET /maximo/oslc/os/MXWODETAIL` |
| Assets | MXASSET | `GET /maximo/oslc/os/MXASSET` |
| Service Requests | MXSR | `GET /maximo/oslc/os/MXSR` |
| Purchase Orders | MXPO | `GET /maximo/oslc/os/MXPO` |
| Locations | MXLOCATION | `GET /maximo/oslc/os/MXLOCATION` |
| Inventory | MXINVENTORY | `GET /maximo/oslc/os/MXINVENTORY` |
| Labor | MXLABOR | `GET /maximo/oslc/os/MXLABOR` |
| Items | MXITEM | `GET /maximo/oslc/os/MXITEM` |
| WO Tracking | MXWOTRACK | `GET /maximo/oslc/os/MXWOTRACK` |
| Requisitions | MXPR | `GET /maximo/oslc/os/MXPR` |
| Custom | MXCUSTOM | `GET /maximo/oslc/os/MXCUSTOM` |

**Common Object Structures:**
- `MXWODETAIL` - Work Order Detail (recommended, includes all fields)
- `MXWO` - Work Order (basic fields)
- `MXASSET` - Assets
- `MXLOCATION` - Locations
- `MXSR` - Service Requests
- `MXPO` - Purchase Orders
- `MXINVENTORY` - Inventory
- `MXLABOR` - Labor
- `MXITEM` - Item Master
- `MXPR` - Purchase Requisitions
- `MXPM` - Preventive Maintenance
- `MXWOTRACK` - Work Order Status History

---

## Query Parameters

### Required Parameters

| Parameter | Type | Description | Example |
|-----------|------|-------------|---------|
| `pageno` | string | Page number (0-indexed) | `0` |
| `pagesize` | string | Records per page (1-1000) | `1000` |

### Optional Parameters

| Parameter | Type | Description | Example |
|-----------|------|-------------|---------|
| `lean` | string | Lean mode (improved performance) | `1` |
| `oslc.where` | string | OSLC WHERE clause filter | `worktype='OUTAGE'` |
| `oslc.select` | string | Field selection (comma-separated) | `wonum,status,priority` |
| `oslc.orderBy` | string | Sort order (`+` asc, `-` desc) | `+reportdate` |

### OSLC WHERE Clause Syntax

**Operators:**
- Equality: `field='value'`
- Comparison: `field>=value`, `field<=value`, `field!=value`
- IN clause: `field in ['val1','val2']`
- AND/OR: `condition1 and condition2`, `condition1 or condition2`
- Date/Time: `timestamp>='2024-01-01T00:00:00'`

**Examples:**
```
worktype='OUTAGE'
status in ['INPRG','WAPPR','WSCH']
wopriority in [1,2]
reportdate>='2024-01-01T00:00:00'
reportdate<='2024-12-31T23:59:59'
worktype='OUTAGE' and status in ['INPRG','WAPPR']
(actlabcost + actmatcost) > 5000
```

---

## Pagination Strategy

**Type:** Page-based pagination

**Algorithm:**
1. Start with `pageno=0`
2. Request `pagesize` records (max 1000)
3. Process returned records
4. If `len(records) < pagesize`: stop (last page)
5. Otherwise: increment `pageno` and repeat

**Example:**
```python
page_num = 0
page_size = 1000
all_records = []

while True:
    params = {"pageno": str(page_num), "pagesize": str(page_size), "lean": "1"}
    response = requests.get(url, params=params, auth=auth)
    data = response.json()
    records = data.get("member", data.get("rdfs:member", []))
    
    if not records:
        break
    
    all_records.extend(records)
    
    if len(records) < page_size:
        break  # Last page
    
    page_num += 1
```

**Response Format:**
```json
{
  "member": [
    { "wonum": "WO001", "status": "INPRG", ... },
    { "wonum": "WO002", "status": "COMP", ... }
  ],
  "responseInfo": {
    "totalCount": 2500,
    "pagenum": 0
  }
}
```

**Alternative Format:**
```json
{
  "rdfs:member": [ ... ]
}
```

**Note:** Always check for both `member` and `rdfs:member` keys.

---

## Schemas for Supported Modules

The connector provides pre-defined schemas for 11+ common Maximo modules. Each schema is optimized with appropriate data types for PySpark.

### Schema Summary

| Module | Object Structure | Fields | Primary Key(s) | Cursor Field | Description |
|--------|-----------------|--------|----------------|--------------|-------------|
| Work Orders | MXWODETAIL | 37 | wonum | reportdate | Complete work order details |
| Assets | MXASSET | 30 | assetnum | changedate | Asset master data |
| Service Requests | MXSR | 25 | ticketid | reportdate | Service request tickets |
| Purchase Orders | MXPO | 28 | ponum | orderdate | Purchase order data |
| Locations | MXLOCATION | 22 | location | changedate | Location master data |
| Inventory | MXINVENTORY | 26 | itemnum, location, siteid | changedate | Inventory balances |
| Labor | MXLABOR | 20 | laborcode | changedate | Labor master data |
| WO Tracking | MXWOTRACK | 15 | wonum, statusdate | statusdate | Work order status history |
| Item Master | MXITEM | 24 | itemnum | changedate | Item master data |
| Purchase Requisitions | MXPR | 22 | prnum | requesteddate | Purchase requisition data |

**Note:** For detailed field lists of each module, see `sources/maximo/schemas.py`.

### Dynamic Schema Discovery

For object structures not in the predefined list, the connector automatically:

1. **Fetches Sample Record** - Queries 1 record from the API
2. **Infers Data Types** - Analyzes field values to determine types:
   - **Timestamp**: ISO 8601 strings (e.g., "2024-01-15T10:30:00Z")
   - **Integer/Long**: Numeric values (Long for values > 2^31)
   - **Double**: Floating-point numbers
   - **Boolean**: true/false, yes/no, 1/0 strings
   - **String**: Default fallback for all other values
3. **Creates PySpark Schema** - Builds StructType dynamically
4. **Caches Schema** - Reuses for subsequent reads

**Usage Example:**
```python
# Dynamic schema discovery for custom object structure
table_options = {
    "objectstructure": "MXCUSTOM",
    "schema_mode": "dynamic"
}
df = connector.read_batch(table_options)
```

---

## Work Order Schema (MXWODETAIL)

### Complete Field List (37 fields)

| Field Name | Data Type | Nullable | Description | Example Value |
|------------|-----------|----------|-------------|---------------|
| `wonum` | String | Yes | Work order number (Primary Key) | "WO12345" |
| `description` | String | Yes | Work order description | "Power outage on Main Street" |
| `status` | String | Yes | Current work order status | "INPRG", "COMP", "CLOSE" |
| `statusdate` | Timestamp | Yes | Date/time of last status change | "2024-01-15T10:30:00Z" |
| `worktype` | String | Yes | Work order type code | "OUTAGE", "PM", "EM", "CM" |
| `priority` | Integer | Yes | Priority level (1-5) | 1, 2, 3, 4, 5 |
| `wopriority` | Integer | Yes | Work order priority (same as priority) | 1 |
| `location` | String | Yes | Location code/identifier | "SITE-001", "SUBSTATION-A" |
| `assetnum` | String | Yes | Asset number associated with WO | "ASSET-123", "TRANS-456" |
| `reportdate` | Timestamp | Yes | **Date/time work order was reported (Cursor Field)** | "2024-01-15T09:00:00Z" |
| `actstart` | Timestamp | Yes | Actual start date/time | "2024-01-15T10:00:00Z" |
| `actfinish` | Timestamp | Yes | Actual finish date/time | "2024-01-15T16:30:00Z" |
| `schedstart` | Timestamp | Yes | Scheduled start date/time | "2024-01-15T09:00:00Z" |
| `schedfinish` | Timestamp | Yes | Scheduled finish date/time | "2024-01-15T17:00:00Z" |
| `supervisor` | String | Yes | Supervisor user ID | "SUPER-01", "JOHN.DOE" |
| `crew` | String | Yes | Crew identifier | "CREW-A", "LINECREW-01" |
| `vendor` | String | Yes | Vendor/contractor name | "ABC Contractors", "PowerCo" |
| `failurecode` | String | Yes | Failure/issue code | "POWER-OUT", "EQUIP-FAIL" |
| `problemcode` | String | Yes | Problem classification code | "EQUIPMENT", "WEATHER" |
| `estdur` | Double | Yes | Estimated duration in hours | 8.0, 4.5 |
| `actlabcost` | Double | Yes | Actual labor cost (USD) | 500.00, 1250.50 |
| `actmatcost` | Double | Yes | Actual material cost (USD) | 1000.00, 2500.75 |
| `acttoolcost` | Double | Yes | Actual tool/equipment cost (USD) | 50.00, 150.25 |
| `actservcost` | Double | Yes | Actual service cost (USD) | 0.00, 500.00 |
| `actlabhrs` | Double | Yes | Actual labor hours worked | 8.0, 12.5 |
| `estlabcost` | Double | Yes | Estimated labor cost (USD) | 500.00 |
| `estmatcost` | Double | Yes | Estimated material cost (USD) | 1000.00 |
| `siteid` | String | Yes | Site identifier | "SITE01", "CENTRAL" |
| `orgid` | String | Yes | Organization identifier | "ORG01", "ELECTRIC" |
| `glaccount` | String | Yes | General ledger account code | "GL-12345", "6000-100" |
| `workorderid` | Long | Yes | Work order numeric ID | 12345, 67890 |
| `ownergroup` | String | Yes | Owner group name | "UTILITY", "OPERATIONS" |
| `persongroup` | String | Yes | Person group name | "OPERATIONS", "MAINTENANCE" |
| `lead` | String | Yes | Lead/foreman identifier | "LEAD-001", "FOREMAN-A" |
| `crewworkgroup` | String | Yes | Crew work group | "FIELDOPS", "LINECREWS" |
| `historyflag` | Boolean | Yes | Is historical record flag | true, false |
| `istask` | Boolean | Yes | Is task (vs parent WO) flag | true, false |

### Field Notes

**Primary Key:** `wonum` (string-based work order number)

**Cursor Field:** `reportdate` (timestamp when WO was created/reported)
- Use for incremental ingestion
- Always present for work orders
- Monotonically increasing (new WOs have later dates)
- Format: ISO 8601 timestamp

**Status Values** (common):
- `INPRG` - In Progress
- `WAPPR` - Waiting on Approval
- `APPR` - Approved
- `WSCH` - Waiting to be Scheduled
- `COMP` - Completed
- `CLOSE` - Closed
- `CAN` - Canceled

**Work Type Values** (utility-specific):
- `OUTAGE` - Power outage restoration
- `PM` - Preventive maintenance
- `EM` - Emergency work
- `CM` - Corrective maintenance
- `INSP` - Inspections
- `PROJ` - Project work
- `CAP` - Capital improvements

---

## Python Read Path

### Minimal Example

```python
import requests
from requests.auth import HTTPBasicAuth
import json

# Configuration
BASE_URL = "https://maximo.company.com"
USERNAME = "admin"
PASSWORD = "password"
OBJECT_STRUCTURE = "MXWODETAIL"

# Build endpoint
url = f"{BASE_URL}/maximo/oslc/os/{OBJECT_STRUCTURE}"

# Set up authentication
auth = HTTPBasicAuth(USERNAME, PASSWORD)

# Query parameters
params = {
    "lean": "1",
    "pageno": "0",
    "pagesize": "100",
    "oslc.where": "worktype='OUTAGE' and status='INPRG'",
    "oslc.select": "wonum,description,status,reportdate,priority"
}

# Make request
response = requests.get(
    url,
    params=params,
    auth=auth,
    headers={"Content-Type": "application/json", "Accept": "application/json"},
    timeout=30
)

# Parse response
response.raise_for_status()
data = response.json()

# Extract records (check both formats)
records = data.get("member", data.get("rdfs:member", []))

print(f"Retrieved {len(records)} work orders")
for wo in records[:5]:
    print(f"  {wo['wonum']}: {wo['description']}")
```

### Full Pagination Example

```python
def fetch_all_work_orders(base_url, auth, filters=None):
    """Fetch all work orders with pagination."""
all_records = []
page_num = 0
page_size = 1000

while True:
    params = {
        "lean": "1",
        "pageno": str(page_num),
        "pagesize": str(page_size),
        }
        
        if filters:
            params["oslc.where"] = filters
        
        response = requests.get(
            f"{base_url}/maximo/oslc/os/MXWODETAIL",
            params=params,
            auth=auth,
            headers={"Content-Type": "application/json"},
            timeout=30
        )
        
    response.raise_for_status()
    data = response.json()
    records = data.get("member", data.get("rdfs:member", []))
    
    if not records:
        break
    
    all_records.extend(records)
    
        # Check if this was the last page
    if len(records) < page_size:
        break
    
    page_num += 1

    return all_records

# Usage
auth = HTTPBasicAuth("username", "password")
work_orders = fetch_all_work_orders(
    "https://maximo.company.com",
    auth,
    filters="worktype='OUTAGE' and status='INPRG'"
)
```

---

## Incremental Read Strategy

### Strategy Overview

**Ingestion Type:** Incremental (append-only)

**Cursor Field:** `reportdate` (Timestamp)

**Primary Key:** `wonum` (String)

**Delete Handling:** Not supported (Maximo doesn't expose delete events via API)

### Implementation Details

**Initial Load:**
```python
# No date filter - fetch all work orders
params = {
    "lean": "1",
    "pageno": "0",
    "pagesize": "1000",
    "oslc.orderBy": "+reportdate"  # Sort by reportdate ascending
}
```

**Incremental Load:**
```python
# Fetch only records after last watermark
last_watermark = "2024-01-15T10:00:00"  # From previous run

params = {
    "lean": "1",
    "pageno": "0",
    "pagesize": "1000",
    "oslc.where": f"reportdate>='{last_watermark}'",
    "oslc.orderBy": "+reportdate"
}
```

**Lookback Window (Optional):**
```python
from datetime import datetime, timedelta

# 1-hour lookback for late-arriving records
lookback = datetime.now() - timedelta(hours=1)
watermark_with_lookback = lookback.strftime("%Y-%m-%dT%H:%M:%S")

params["oslc.where"] = f"reportdate>='{watermark_with_lookback}'"
```

**Update Detection:**
- Work orders can be updated after creation
- `statusdate` tracks last status change
- For full change tracking, use both `reportdate` and `statusdate`
- Consider periodic full refresh (e.g., daily) to catch all updates

**Deduplication:**
```python
# Use primary key to deduplicate
df = df.dropDuplicates(["wonum"])

# Or keep latest version
from pyspark.sql.functions import row_number
from pyspark.sql.window import Window

window = Window.partitionBy("wonum").orderBy(df.statusdate.desc())
df = df.withColumn("rn", row_number().over(window)) \
    .filter("rn = 1") \
    .drop("rn")
```

---

## Response Format

### Successful Response

```json
{
  "responseInfo": {
    "href": "https://maximo.com/maximo/oslc/os/MXWODETAIL",
    "totalCount": 2500,
    "pagenum": 0
  },
  "member": [
    {
      "wonum": "WO12345",
      "description": "Power outage restoration - Main St",
      "status": "INPRG",
      "statusdate": "2024-01-15T10:30:00+00:00",
      "worktype": "OUTAGE",
      "priority": 1,
      "wopriority": 1,
      "location": "SITE-001",
      "assetnum": "TRANS-123",
      "reportdate": "2024-01-15T09:00:00+00:00",
      "actstart": "2024-01-15T09:30:00+00:00",
      "actfinish": null,
      "schedstart": "2024-01-15T09:00:00+00:00",
      "schedfinish": "2024-01-15T17:00:00+00:00",
      "supervisor": "JOHN.DOE",
      "crew": "CREW-A",
      "vendor": null,
      "failurecode": "POWER-OUT",
      "problemcode": "EQUIPMENT",
      "estdur": 8.0,
      "actlabcost": 500.0,
      "actmatcost": 1000.0,
      "acttoolcost": 50.0,
      "actservcost": 0.0,
      "actlabhrs": 8.0,
      "estlabcost": 500.0,
      "estmatcost": 1000.0,
      "siteid": "SITE01",
      "orgid": "ORG01",
      "glaccount": "GL-12345",
      "workorderid": 12345,
      "ownergroup": "UTILITY",
      "persongroup": "OPERATIONS",
      "lead": "LEAD-001",
      "crewworkgroup": "FIELDOPS",
      "historyflag": false,
      "istask": false
    }
  ]
}
```

### Alternative Response Format

Some Maximo versions use `rdfs:member` instead of `member`:

```json
{
  "rdfs:member": [ ... ]
}
```

**Implementation Note:** Always check both keys.

---

## Known Quirks & Edge Cases

### 1. Response Format Variations
- **Issue:** Some installations return `member`, others return `rdfs:member`
- **Solution:** Check both keys: `data.get("member", data.get("rdfs:member", []))`

### 2. Timestamp Format Inconsistencies
- **Standard:** ISO 8601 with timezone: `"2024-01-15T10:30:00+00:00"` or `"2024-01-15T10:30:00Z"`
- **Variations:** May include or exclude timezone
- **Solution:** Parse with timezone handling, strip `Z` and `+offset`

### 3. Null vs Missing Fields
- **Issue:** Fields may be absent from JSON or explicitly `null`
- **Solution:** Use `record.get(field_name)` which returns `None` for missing keys

### 4. SSL Certificate Issues (On-Premise)
- **Issue:** On-premise installations often use self-signed certificates
- **Solutions:**
  - Development: `verify=False` (NOT for production!)
  - Production: `verify="/path/to/ca-bundle.crt"`

### 5. API Path Variations
- **Current versions:** `/maximo/oslc/os/{object}`
- **Legacy versions:** `/maximo/oslc/{object}`
- **Custom:** May have different context root
- **Solution:** Make API path configurable

### 6. Rate Limiting
- **Behavior:** Not explicitly documented in official docs
- **Observation:** No hard rate limits, but large requests may timeout
- **Recommendation:** Use `pagesize=1000` and timeout of 30-60 seconds

### 7. Field Name Case Sensitivity
- **Behavior:** Field names are case-sensitive in OSLC queries
- **Example:** Use `worktype` not `workType` or `WORKTYPE`

### 8. Boolean Field Representation
- **Formats:** 
  - String: `"true"`, `"false"` (lowercase)
  - Integer: `1`, `0`
  - Boolean: `true`, `false` (JSON)
- **Solution:** Handle all three formats in parsing

### 9. Large Integer IDs
- **Issue:** `workorderid` can exceed 32-bit integer range
- **Solution:** Use `LongType` (64-bit) instead of `IntegerType`

### 10. Empty Result Sets
- **Issue:** Empty pages may return `{"member": []}` or omit `member` key entirely
- **Solution:** Default to empty list: `data.get("member", [])`

---

## Request/Response Examples

### Example 1: Get All Active Outages

**Request:**
```http
GET /maximo/oslc/os/MXWODETAIL?lean=1&pageno=0&pagesize=100&oslc.where=worktype='OUTAGE'%20and%20status='INPRG' HTTP/1.1
Host: maximo.company.com
Authorization: Basic YWRtaW46cGFzc3dvcmQ=
Content-Type: application/json
Accept: application/json
```

**Response:**
```json
{
  "member": [
    {
      "wonum": "WO001",
      "description": "Outage at Main St",
      "status": "INPRG",
      "worktype": "OUTAGE",
      "priority": 1,
      "reportdate": "2024-01-15T09:00:00Z"
    }
  ]
}
```

### Example 2: Incremental Load with Date Filter

**Request:**
```http
GET /maximo/oslc/os/MXWODETAIL?lean=1&pageno=0&pagesize=1000&oslc.where=reportdate>='2024-01-15T00:00:00'&oslc.orderBy=+reportdate HTTP/1.1
```

### Example 3: Field Selection

**Request:**
```http
GET /maximo/oslc/os/MXWODETAIL?lean=1&pageno=0&pagesize=100&oslc.select=wonum,description,status,priority HTTP/1.1
```

**Response:**
```json
{
  "member": [
    {
      "wonum": "WO001",
      "description": "Outage",
      "status": "INPRG",
      "priority": 1
    }
  ]
}
```

---

## Error Responses

### 401 Unauthorized
```json
{
  "Error": {
    "message": "BMXAA0025E - Invalid username or password"
  }
}
```

### 404 Not Found
```json
{
  "Error": {
    "message": "BMXAA1234E - Object structure INVALID not found"
  }
}
```

### 400 Bad Request
```json
{
  "Error": {
    "message": "BMXAA5678E - Invalid OSLC query syntax"
  }
}
```

---

## Sources

1. **IBM Maximo REST API Documentation**  
   https://www.ibm.com/docs/en/mam/7.6.1?topic=apis-maximo-rest-api

2. **IBM Maximo OSLC Querying**  
   https://www.ibm.com/docs/en/mam/7.6.1?topic=oslc-querying-objects

3. **IBM Maximo Authentication**  
   https://www.ibm.com/docs/en/mam/7.6.1?topic=api-authentication

4. **IBM Maximo Work Order Object**  
   https://www.ibm.com/docs/en/mam/7.6.1?topic=objects-work-order

5. **LakeFlow Community Connectors Template**  
   https://github.com/yyoli-db/lakeflow-community-connectors

6. **PySpark Data Source API**  
   https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataSource.html
