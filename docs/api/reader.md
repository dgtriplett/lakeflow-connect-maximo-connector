# API Reference: MaximoDataSourceReader

## Overview

The `MaximoDataSourceReader` class handles the actual data retrieval from IBM Maximo APIs.

## Class: MaximoDataSourceReader

```python
class MaximoDataSourceReader(DataSourceReader)
```

This class is typically not instantiated directly by users. It's created by the `MaximoDataSource.reader()` method.

## Constructor

```python
MaximoDataSourceReader(options: Dict[str, str], schema: StructType)
```

**Parameters:**
- `options` (Dict[str, str]): Configuration options
- `schema` (StructType): Target schema for data

**Raises:**
- `ValueError`: If required options are missing

## Attributes

### Connection Attributes

- `maximo_url` (str): Base Maximo URL
- `username` (str): Authentication username
- `password` (str): Authentication password
- `apikey` (str): API key for authentication
- `object_structure` (str): Maximo object structure (default: "MXWODETAIL")

### Filter Attributes

- `filter` (str): Custom OSLC WHERE clause
- `fields` (str): Comma-separated field list
- `priority` (str): Priority filter
- `worktype` (str): Work type filter
- `status` (str): Status filter
- `start_date` (str): Start date filter
- `end_date` (str): End date filter

### Performance Attributes

- `page_size` (int): Records per API request (default: 1000)
- `timeout` (int): Request timeout in seconds (default: 30)

## Methods

### read(partition)

Main method that reads data from Maximo.

**Parameters:**
- `partition`: Partition information (unused for batch reads)

**Yields:**
- `tuple`: Tuples of work order data matching the schema

**Usage:**
```python
# Typically called internally by Spark
for record in reader.read(None):
    print(record)
```

### Internal Methods

These methods are used internally but can be useful for understanding the implementation:

#### _build_auth()

Builds HTTP Basic Authentication object.

**Returns:**
- `HTTPBasicAuth` or `None`

#### _build_headers()

Builds HTTP headers for API requests.

**Returns:**
- `Dict[str, str]`: Dictionary of headers

#### _build_query_params(page_num)

Builds OSLC query parameters.

**Parameters:**
- `page_num` (int): Page number (0-indexed)

**Returns:**
- `Dict[str, Any]`: Query parameters

**Example Parameters:**
```python
{
    "lean": "1",
    "pageno": "0",
    "pagesize": "1000",
    "oslc.where": "worktype='OUTAGE' and status='INPRG'",
    "oslc.select": "wonum,status,priority"
}
```

#### _fetch_page(page_num)

Fetches a single page of data from Maximo.

**Parameters:**
- `page_num` (int): Page number to fetch

**Returns:**
- `List[Dict[str, Any]]`: List of work order records

**Raises:**
- `RuntimeError`: If API request fails

#### _parse_datetime(date_str)

Parses Maximo datetime strings.

**Parameters:**
- `date_str` (Optional[str]): Date string from Maximo

**Returns:**
- `Optional[datetime]`: Parsed datetime object

**Supported Formats:**
- ISO format: `"2024-01-15T10:30:00"`
- Date only: `"2024-01-15"`
- With timezone: `"2024-01-15T10:30:00Z"`

#### _map_record_to_schema(record)

Maps a Maximo record to the target schema.

**Parameters:**
- `record` (Dict[str, Any]): Raw record from API

**Returns:**
- `tuple`: Values matching the schema

## Query Building

The reader builds OSLC queries based on the provided options:

### WHERE Clause Construction

```python
# Individual filters
worktype='OUTAGE'
status in ['INPRG','WAPPR']
wopriority in [1,2]
reportdate>='2024-01-01T00:00:00'
reportdate<='2024-12-31T23:59:59'

# Combined with AND
worktype='OUTAGE' and status in ['INPRG','WAPPR'] and wopriority in [1,2]
```

### Field Selection

```python
# Select specific fields
oslc.select=wonum,description,status,priority
```

## Pagination

The reader automatically handles pagination:

1. Starts with page 0
2. Fetches `pagesize` records per request
3. Continues until an incomplete page is returned
4. Yields records as they are fetched

## Type Conversion

The reader automatically converts Maximo data types:

- **String**: Direct conversion to string
- **Integer**: Conversion from string/number to int
- **Double**: Conversion from string/number to float
- **Timestamp**: Parsing of ISO datetime strings
- **Boolean**: Conversion from string ("true"/"false") or int (0/1)

## Error Handling

The reader handles various error conditions:

### Missing Required Options

```python
ValueError: maximo.url is required
ValueError: Either maximo.username/maximo.password or maximo.apikey is required
```

### API Errors

```python
RuntimeError: Failed to fetch data from Maximo: <error details>
```

## Performance Considerations

### Page Size

- Small datasets: 100-500 records
- Large datasets: 500-1000 records
- Very large: Consider multiple reads with date ranges

### Timeouts

- Default: 30 seconds
- Slow networks: 60-120 seconds
- Large queries: Increase timeout accordingly

### Field Selection

Always select only needed fields to reduce data transfer:

```python
.option("maximo.fields", "wonum,status,priority")
```

## Example Usage

### Direct Usage (Advanced)

```python
from pyspark.sql.types import StructType, StructField, StringType
from maximo_connector.datasource import MaximoDataSourceReader

options = {
    "maximo.url": "https://your-instance.com",
    "maximo.username": "user",
    "maximo.password": "pass",
    "maximo.worktype": "OUTAGE"
}

schema = StructType([
    StructField("wonum", StringType()),
    StructField("status", StringType())
])

reader = MaximoDataSourceReader(options, schema)

# Read data
for record in reader.read(None):
    print(record)
```

### Typical Usage (Through DataSource)

```python
# Use through the data source API (recommended)
df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-instance.com") \
    .option("maximo.username", "user") \
    .option("maximo.password", "pass") \
    .load()
```

## See Also

- [MaximoDataSource](datasource.md)
- [Configuration Guide](../getting-started/configuration.md)
- [Examples](../examples/outage-restoration.md)

