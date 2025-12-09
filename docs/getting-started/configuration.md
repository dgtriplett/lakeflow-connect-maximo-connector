# Configuration Options

Complete reference for all configuration options supported by the Maximo PySpark connector.

## Connection Options

### maximo.url

- **Type**: String
- **Required**: Yes
- **Description**: The base URL of your Maximo instance
- **Example**: `https://your-maximo-instance.com`

```python
.option("maximo.url", "https://your-maximo-instance.com")
```

## Authentication Options

You must provide either username/password OR an API key.

### maximo.username

- **Type**: String
- **Required**: Yes (if not using API key)
- **Description**: Maximo username for basic authentication
- **Example**: `admin`

```python
.option("maximo.username", "your_username")
```

### maximo.password

- **Type**: String
- **Required**: Yes (if not using API key)
- **Description**: Maximo password for basic authentication
- **Example**: `your_password`

```python
.option("maximo.password", "your_password")
```

### maximo.apikey

- **Type**: String
- **Required**: Yes (if not using username/password)
- **Description**: API key for authentication (alternative to username/password)
- **Example**: `abc123def456`

```python
.option("maximo.apikey", "your_api_key")
```

## Data Source Options

### maximo.objectstructure

- **Type**: String
- **Required**: No
- **Default**: `MXWODETAIL`
- **Description**: The Maximo object structure to query
- **Common Values**: `MXWODETAIL`, `MXWO`, `MXASSET`, `MXSR`

```python
.option("maximo.objectstructure", "MXWODETAIL")
```

### maximo.fields

- **Type**: String (comma-separated)
- **Required**: No
- **Default**: All fields
- **Description**: Comma-separated list of fields to retrieve
- **Example**: `wonum,description,status,priority`

```python
.option("maximo.fields", "wonum,description,status,priority,reportdate")
```

## Filtering Options

### maximo.filter

- **Type**: String
- **Required**: No
- **Description**: Custom OSLC WHERE clause for filtering
- **Example**: `status='INPRG' and priority<=2`

```python
.option("maximo.filter", "worktype='OUTAGE' and status in ['INPRG','WAPPR']")
```

### maximo.worktype

- **Type**: String (comma-separated)
- **Required**: No
- **Description**: Filter by work order type
- **Common Values**: `OUTAGE`, `PM`, `CM`, `EM`, `INSP`

```python
.option("maximo.worktype", "OUTAGE")
# Multiple types
.option("maximo.worktype", "OUTAGE,EM")
```

### maximo.status

- **Type**: String (comma-separated)
- **Required**: No
- **Description**: Filter by work order status
- **Common Values**: `INPRG`, `WAPPR`, `APPR`, `COMP`, `CLOSE`, `WSCH`

```python
.option("maximo.status", "INPRG")
# Multiple statuses
.option("maximo.status", "INPRG,WAPPR,WSCH")
```

### maximo.priority

- **Type**: String (comma-separated)
- **Required**: No
- **Description**: Filter by priority level(s)
- **Example**: `1` or `1,2,3`

```python
.option("maximo.priority", "1,2")
```

### maximo.startdate

- **Type**: String (YYYY-MM-DD)
- **Required**: No
- **Description**: Filter work orders reported on or after this date
- **Example**: `2024-01-01`

```python
.option("maximo.startdate", "2024-01-01")
```

### maximo.enddate

- **Type**: String (YYYY-MM-DD)
- **Required**: No
- **Description**: Filter work orders reported on or before this date
- **Example**: `2024-12-31`

```python
.option("maximo.enddate", "2024-12-31")
```

## Performance Options

### maximo.pagesize

- **Type**: Integer
- **Required**: No
- **Default**: `1000`
- **Description**: Number of records to fetch per API request
- **Range**: 1-1000
- **Recommendation**: Use 500-1000 for optimal performance

```python
.option("maximo.pagesize", "500")
```

### maximo.timeout

- **Type**: Integer (seconds)
- **Required**: No
- **Default**: `30`
- **Description**: HTTP request timeout in seconds
- **Recommendation**: Increase for slow networks or large datasets

```python
.option("maximo.timeout", "60")
```

## Complete Configuration Example

```python
df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.objectstructure", "MXWODETAIL") \
    .option("maximo.worktype", "OUTAGE") \
    .option("maximo.status", "INPRG,WAPPR") \
    .option("maximo.priority", "1,2") \
    .option("maximo.startdate", "2024-01-01") \
    .option("maximo.enddate", "2024-12-31") \
    .option("maximo.fields", "wonum,description,status,priority,reportdate") \
    .option("maximo.pagesize", "500") \
    .option("maximo.timeout", "60") \
    .load()
```

## On-Premise Configuration Example

For on-premise Maximo installations with self-signed certificates:

```python
# Development/Testing (self-signed cert, disable verification)
df = spark.read.format("maximo") \
    .option("maximo.url", "https://on-prem-maximo.company.com") \
    .option("maximo.username", "admin") \
    .option("maximo.password", "password") \
    .option("maximo.verify_ssl", "false") \
    .load()

# Production (with custom CA certificate)
df = spark.read.format("maximo") \
    .option("maximo.url", "https://on-prem-maximo.company.com") \
    .option("maximo.username", "admin") \
    .option("maximo.password", "password") \
    .option("maximo.ssl_cert", "/etc/ssl/certs/company-ca.crt") \
    .load()

# Older Maximo version with custom API path
df = spark.read.format("maximo") \
    .option("maximo.url", "https://legacy-maximo.company.com") \
    .option("maximo.username", "admin") \
    .option("maximo.password", "password") \
    .option("maximo.api_path", "maximo/oslc") \
    .option("maximo.verify_ssl", "false") \
    .load()
```

## Schema Fields

The default schema includes the following fields:

| Field | Type | Description |
|-------|------|-------------|
| wonum | String | Work order number |
| description | String | Work order description |
| status | String | Current status |
| statusdate | Timestamp | Status change date |
| worktype | String | Work order type |
| priority | Integer | Priority level |
| wopriority | Integer | Work order priority |
| location | String | Location code |
| assetnum | String | Asset number |
| reportdate | Timestamp | Date reported |
| actstart | Timestamp | Actual start date |
| actfinish | Timestamp | Actual finish date |
| schedstart | Timestamp | Scheduled start date |
| schedfinish | Timestamp | Scheduled finish date |
| supervisor | String | Supervisor ID |
| crew | String | Crew ID |
| vendor | String | Vendor name |
| failurecode | String | Failure code |
| problemcode | String | Problem code |
| estdur | Double | Estimated duration |
| actlabcost | Double | Actual labor cost |
| actmatcost | Double | Actual material cost |
| acttoolcost | Double | Actual tool cost |
| actservcost | Double | Actual service cost |
| actlabhrs | Double | Actual labor hours |
| estlabcost | Double | Estimated labor cost |
| estmatcost | Double | Estimated material cost |
| siteid | String | Site ID |
| orgid | String | Organization ID |
| glaccount | String | GL account |
| workorderid | Integer | Work order ID |
| ownergroup | String | Owner group |
| persongroup | String | Person group |
| lead | String | Lead ID |
| crewworkgroup | String | Crew work group |
| historyflag | Boolean | History flag |
| istask | Boolean | Is task flag |

## Best Practices

### Security

1. **Never hardcode credentials** in your code
2. Use environment variables or secrets management:

```python
import os

df = spark.read.format("maximo") \
    .option("maximo.url", os.getenv("MAXIMO_URL")) \
    .option("maximo.username", os.getenv("MAXIMO_USERNAME")) \
    .option("maximo.password", os.getenv("MAXIMO_PASSWORD")) \
    .load()
```

3. In Databricks, use secrets:

```python
maximo_url = dbutils.secrets.get(scope="maximo", key="url")
username = dbutils.secrets.get(scope="maximo", key="username")
password = dbutils.secrets.get(scope="maximo", key="password")
```

### Performance

1. **Use field selection** to reduce data transfer:
   ```python
   .option("maximo.fields", "wonum,status,priority")
   ```

2. **Apply filters** to reduce the dataset:
   ```python
   .option("maximo.status", "INPRG,WAPPR")
   ```

3. **Use appropriate page sizes**:
   - Small datasets: 100-500
   - Large datasets: 500-1000

4. **Increase timeout** for large queries:
   ```python
   .option("maximo.timeout", "120")
   ```

### Error Handling

Wrap your Maximo reads in try-except blocks:

```python
try:
    df = spark.read.format("maximo") \
        .option("maximo.url", maximo_url) \
        .option("maximo.username", username) \
        .option("maximo.password", password) \
        .load()
    
    print(f"Successfully loaded {df.count()} records")
    
except Exception as e:
    print(f"Error loading data from Maximo: {str(e)}")
    # Handle error appropriately
```

## Next Steps

- [Usage Examples](../usage/basic.md)
- [Filtering Guide](../usage/filtering.md)
- [API Reference](../api/datasource.md)

