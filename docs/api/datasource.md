# API Reference: MaximoDataSource

## Overview

The `MaximoDataSource` class is the main entry point for connecting to IBM Maximo from PySpark.

## Class: MaximoDataSource

```python
class MaximoDataSource(DataSource)
```

### Methods

#### name()

Returns the name identifier for this data source.

**Returns:**
- `str`: The string `"maximo"`

**Usage:**
```python
from maximo_connector import MaximoDataSource

print(MaximoDataSource.name())  # Output: "maximo"
```

#### schema()

Returns the default schema for Maximo work order data as a string.

**Returns:**
- `str`: DDL-style schema string

**Usage:**
```python
ds = MaximoDataSource(spark=spark, options={})
print(ds.schema())
```

**Default Schema Fields:**
- `wonum` (String): Work order number
- `description` (String): Work order description  
- `status` (String): Current status
- `statusdate` (Timestamp): Status change date
- `worktype` (String): Work order type
- `priority` (Integer): Priority level
- `location` (String): Location code
- `assetnum` (String): Asset number
- `reportdate` (Timestamp): Date reported
- `actstart` (Timestamp): Actual start date
- `actfinish` (Timestamp): Actual finish date
- `schedstart` (Timestamp): Scheduled start date
- `schedfinish` (Timestamp): Scheduled finish date
- And many more...

#### reader(schema)

Creates a reader instance for reading data from Maximo.

**Parameters:**
- `schema` (StructType): The target schema for the data

**Returns:**
- `MaximoDataSourceReader`: A reader instance

**Usage:**
```python
from pyspark.sql.types import StructType, StructField, StringType

schema = StructType([
    StructField("wonum", StringType()),
    StructField("status", StringType())
])

ds = MaximoDataSource(spark=spark, options={"maximo.url": "..."})
reader = ds.reader(schema)
```

## Registration

To use the data source, you must register it with your Spark session:

```python
from pyspark.sql import SparkSession
from maximo_connector import MaximoDataSource

spark = SparkSession.builder.appName("app").getOrCreate()
spark.dataSource.register(MaximoDataSource)
```

## Reading Data

Once registered, use the `format()` method with the data source name:

```python
df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-instance.com") \
    .option("maximo.username", "user") \
    .option("maximo.password", "pass") \
    .load()
```

## Configuration Options

See the [Configuration Guide](../getting-started/configuration.md) for all available options.

## Examples

### Basic Read

```python
df = spark.read.format("maximo") \
    .option("maximo.url", url) \
    .option("maximo.username", user) \
    .option("maximo.password", pwd) \
    .load()
```

### Filtered Read

```python
df = spark.read.format("maximo") \
    .option("maximo.url", url) \
    .option("maximo.username", user) \
    .option("maximo.password", pwd) \
    .option("maximo.worktype", "OUTAGE") \
    .option("maximo.status", "INPRG") \
    .load()
```

### Field Selection

```python
df = spark.read.format("maximo") \
    .option("maximo.url", url) \
    .option("maximo.username", user) \
    .option("maximo.password", pwd) \
    .option("maximo.fields", "wonum,status,priority") \
    .load()
```

## Error Handling

The data source raises exceptions for:

- Missing required options (`maximo.url`, authentication)
- Connection failures
- Invalid API responses
- Timeout errors

Always wrap your reads in try-except blocks:

```python
try:
    df = spark.read.format("maximo") \
        .option("maximo.url", url) \
        .option("maximo.username", user) \
        .option("maximo.password", pwd) \
        .load()
except Exception as e:
    print(f"Error: {e}")
```

## See Also

- [MaximoDataSourceReader](reader.md)
- [Configuration Guide](../getting-started/configuration.md)
- [Examples](../examples/outage-restoration.md)

