# IBM Maximo PySpark Connector

A custom PySpark data source for reading work order data from IBM Maximo, designed for utility companies managing outage restoration and maintenance operations.

## Features

- 🔌 **Direct Integration**: Connect to IBM Maximo REST/OSLC APIs
- 📊 **Work Order Data**: Pull work orders with filtering capabilities
- ⚡ **Batch Processing**: Efficient batch data loading
- 🔍 **Flexible Filtering**: Filter by status, type, priority, date range
- 🏢 **Utility-Focused**: Optimized for utility company use cases (outage restoration, maintenance, etc.)
- 🔐 **Secure Authentication**: Support for basic auth and API keys

## Quick Start

```python
from pyspark.sql import SparkSession
from maximo_connector import MaximoDataSource

# Create Spark session
spark = SparkSession.builder.appName("maximo-demo").getOrCreate()

# Register the data source
spark.dataSource.register(MaximoDataSource)

# Read work orders
df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .load()

df.show()
```

## Installation

```bash
pip install maximo-pyspark-connector
```

See the [Installation Guide](getting-started/installation.md) for more details.

## Use Cases

### Outage Restoration

Monitor and analyze power outage work orders in real-time:

```python
outage_df = spark.read.format("maximo") \
    .option("maximo.url", maximo_url) \
    .option("maximo.username", username) \
    .option("maximo.password", password) \
    .option("maximo.worktype", "OUTAGE") \
    .option("maximo.status", "INPRG,WAPPR") \
    .load()
```

### Preventive Maintenance

Track and analyze preventive maintenance programs:

```python
pm_df = spark.read.format("maximo") \
    .option("maximo.url", maximo_url) \
    .option("maximo.username", username) \
    .option("maximo.password", password) \
    .option("maximo.worktype", "PM") \
    .option("maximo.status", "COMP") \
    .load()
```

## Documentation

- [Getting Started](getting-started/quickstart.md)
- [Configuration Options](getting-started/configuration.md)
- [Usage Examples](examples/outage-restoration.md)
- [API Reference](api/datasource.md)

## Requirements

- Apache Spark 4.0+ or Databricks Runtime 15.4 LTS+
- Python 3.9-3.12
- IBM Maximo 7.6+ with REST API enabled

## Contributing

Contributions are welcome! Please see our [Contributing Guide](contributing.md) for details.

## License

Apache License 2.0

## Support

For issues and questions, please open an issue on [GitHub](https://github.com/yourusername/maximo-pyspark-connector/issues).

