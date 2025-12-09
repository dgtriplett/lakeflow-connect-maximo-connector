[![Tests](https://github.com/drew-triplett_data/lakeflow-connect-maximo/workflows/Tests/badge.svg)](https://github.com/drew-triplett_data/lakeflow-connect-maximo/actions)
[![Documentation](https://github.com/drew-triplett_data/lakeflow-connect-maximo/workflows/Documentation/badge.svg)](https://drew-triplett_data.github.io/lakeflow-connect-maximo/)
[![Python 3.9+](https://img.shields.io/badge/python-3.9+-blue.svg)](https://www.python.org/downloads/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

# IBM Maximo PySpark Connector

A custom PySpark data source for reading work order data from IBM Maximo, designed for utility companies managing outage restoration and maintenance operations.

## 🌟 Features

- 🔌 **Direct Integration**: Connect to IBM Maximo REST/OSLC APIs
- 📊 **Work Order Data**: Pull work orders with filtering capabilities
- ⚡ **Batch Processing**: Efficient batch data loading
- 🔍 **Flexible Filtering**: Filter by status, type, priority, date range
- 🏢 **Utility-Focused**: Optimized for utility company use cases (outage restoration, maintenance, etc.)
- 🔐 **Secure Authentication**: Support for basic auth and API keys
- 📚 **Well Documented**: Comprehensive guides and examples
- ✅ **Fully Tested**: Complete test suite with high coverage

## 📋 Requirements

- Apache Spark 4.0+ or Databricks Runtime 15.4 LTS+
- Python 3.9-3.12
- IBM Maximo 7.6+ with REST API enabled
- **Works with both Cloud and On-Premise Maximo installations**

## 🚀 Installation

```bash
pip install maximo-pyspark-connector
```

Or install from source:

```bash
git clone https://github.com/drew-triplett_data/lakeflow-connect-maximo.git
cd lakeflow-connect-maximo
pip install -e .
```

## 📖 Quick Start

### Basic Usage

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
    .option("maximo.objectstructure", "MXWODETAIL") \
    .load()

df.show()
```

### Filter Outage Work Orders

```python
# Get active outage restoration work orders
df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.objectstructure", "MXWODETAIL") \
    .option("maximo.worktype", "OUTAGE") \
    .option("maximo.status", "INPRG,WAPPR") \
    .option("maximo.priority", "1,2") \
    .load()

df.show()
```

### Select Specific Fields

```python
# Get specific work order fields
df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-maximo-instance.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.objectstructure", "MXWODETAIL") \
    .option("maximo.fields", "wonum,description,status,worktype,priority,location,reportdate") \
    .load()

df.select("wonum", "description", "status", "priority").show()
```

### On-Premise Maximo

For on-premise installations with self-signed certificates:

```python
# Development/Testing (disable SSL verification)
df = spark.read.format("maximo") \
    .option("maximo.url", "https://on-prem-maximo.company.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.verify_ssl", "false") \
    .load()

# Production (with custom CA certificate)
df = spark.read.format("maximo") \
    .option("maximo.url", "https://on-prem-maximo.company.com") \
    .option("maximo.username", "your_username") \
    .option("maximo.password", "your_password") \
    .option("maximo.ssl_cert", "/path/to/ca-bundle.crt") \
    .load()
```

## 📊 Configuration Options

| Option | Description | Required | Default |
|--------|-------------|----------|---------|
| `maximo.url` | Maximo instance URL | Yes | - |
| `maximo.username` | Authentication username | Yes* | - |
| `maximo.password` | Authentication password | Yes* | - |
| `maximo.apikey` | API key (alternative auth) | Yes* | - |
| `maximo.objectstructure` | Maximo object structure name | No | `MXWODETAIL` |
| `maximo.filter` | WHERE clause filter | No | - |
| `maximo.fields` | Comma-separated field list | No | All fields |
| `maximo.priority` | Filter by priority (comma-separated) | No | - |
| `maximo.worktype` | Filter by work type | No | - |
| `maximo.status` | Filter by status (comma-separated) | No | - |
| `maximo.startdate` | Start date filter (YYYY-MM-DD) | No | - |
| `maximo.enddate` | End date filter (YYYY-MM-DD) | No | - |
| `maximo.pagesize` | API page size | No | `1000` |
| `maximo.timeout` | Request timeout (seconds) | No | `30` |
| `maximo.verify_ssl` | Verify SSL certificates (for on-premise) | No | `true` |
| `maximo.ssl_cert` | Path to CA certificate (for on-premise) | No | - |
| `maximo.api_path` | Custom API path (for legacy versions) | No | `maximo/oslc/os` |

*Either username/password or apikey is required

## 💡 Common Use Cases

### 1. Outage Restoration Dashboard

```python
# Pull all active outage work orders for dashboard
outage_df = spark.read.format("maximo") \
    .option("maximo.url", maximo_url) \
    .option("maximo.username", username) \
    .option("maximo.password", password) \
    .option("maximo.worktype", "OUTAGE") \
    .option("maximo.status", "INPRG,WAPPR") \
    .load()

# Analyze by priority
outage_df.groupBy("priority", "status").count().show()
```

### 2. Preventive Maintenance Analysis

```python
# Get completed preventive maintenance work orders
pm_df = spark.read.format("maximo") \
    .option("maximo.url", maximo_url) \
    .option("maximo.username", username) \
    .option("maximo.password", password) \
    .option("maximo.worktype", "PM") \
    .option("maximo.status", "COMP") \
    .option("maximo.startdate", "2024-01-01") \
    .option("maximo.enddate", "2024-12-31") \
    .load()

# Calculate completion metrics
pm_df.groupBy("asset").count().show()
```

### 3. Emergency Work Orders

```python
# Monitor high-priority emergency work
emergency_df = spark.read.format("maximo") \
    .option("maximo.url", maximo_url) \
    .option("maximo.username", username) \
    .option("maximo.password", password) \
    .option("maximo.worktype", "EM") \
    .option("maximo.priority", "1,2") \
    .load()

emergency_df.select("wonum", "description", "reportdate", "priority").show()
```

## 🔧 Work Order Types for Utilities

The connector supports common utility work order types:

- **OUTAGE**: Power outage restoration
- **PM**: Preventive maintenance
- **EM**: Emergency work
- **CM**: Corrective maintenance
- **INSP**: Inspections
- **PROJ**: Project work
- **CAP**: Capital improvements

## 📚 Documentation

- [Installation Guide](docs/getting-started/installation.md)
- [Quick Start Guide](docs/getting-started/quickstart.md)
- [Configuration Reference](docs/getting-started/configuration.md)
- [API Documentation](docs/api/datasource.md)
- [Examples](examples/)

## 🎯 Examples

Check out the [examples/](examples/) directory for complete working examples:

- [basic_example.py](examples/basic_example.py) - Basic usage
- [outage_restoration.py](examples/outage_restoration.py) - Outage restoration dashboard
- [preventive_maintenance.py](examples/preventive_maintenance.py) - PM analysis
- [advanced_filtering.py](examples/advanced_filtering.py) - Advanced filtering techniques
- [databricks_integration.py](examples/databricks_integration.py) - Databricks integration
- [cost_analysis.py](examples/cost_analysis.py) - Cost analysis across work types

## 🧪 API Compatibility

This connector supports:
- Maximo REST API (v1)
- Maximo OSLC API
- Maximo Manage (Cloud/SaaS)

## 🛠️ Development

### Setup Development Environment

```bash
git clone https://github.com/drew-triplett_data/lakeflow-connect-maximo.git
cd lakeflow-connect-maximo
pip install -e ".[dev]"
```

### Run Tests

```bash
pytest tests/
```

### Code Formatting

```bash
black .
ruff check .
```

## 🤝 Contributing

Contributions are welcome! Please see our [Contributing Guide](CONTRIBUTING.md) for details.

## 📝 License

Apache License 2.0 - see [LICENSE](LICENSE) file for details.

## 📖 Resources

- [IBM Maximo REST API Documentation](https://www.ibm.com/docs/en/mam/7.6.1?topic=apis-maximo-rest-api)
- [PySpark Data Source API](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataSource.html)
- [PySpark Data Sources Template](https://github.com/allisonwang-db/pyspark-data-sources)

## 💬 Support

For issues and questions:
- 🐛 [Report bugs](https://github.com/drew-triplett_data/lakeflow-connect-maximo/issues)
- 💡 [Request features](https://github.com/drew-triplett_data/lakeflow-connect-maximo/issues)
- 💬 [Ask questions](https://github.com/drew-triplett_data/lakeflow-connect-maximo/discussions)

## 🙏 Acknowledgments

This project follows the structure and patterns from [pyspark-data-sources](https://github.com/allisonwang-db/pyspark-data-sources).

---

Made with ❤️ for utility companies managing critical infrastructure
