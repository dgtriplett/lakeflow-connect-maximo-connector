# IBM Maximo LakeFlow Connect Connector

[![Python 3.9+](https://img.shields.io/badge/python-3.9+-blue.svg)](https://www.python.org/downloads/)
[![Apache Spark 4.0+](https://img.shields.io/badge/spark-4.0+-orange.svg)](https://spark.apache.org/)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-green.svg)](LICENSE)

A universal LakeFlow Connect connector for ingesting data from **any IBM Maximo module** into Databricks. Supports Work Orders, Assets, Service Requests, Purchase Orders, Locations, Inventory, and more - with dynamic schema discovery for custom modules.

## 🚀 Quick Start

```python
from pyspark.sql import SparkSession
from sources.maximo import MaximoConnector

spark = SparkSession.builder.getOrCreate()

# Configure connection
connector = MaximoConnector(
    spark=spark,
    options={
        "url": "https://maximo.company.com",
        "username": "admin",
        "password": "password"
    }
)

# Validate configuration
connector.validate_options()

# Read Work Orders
wo_df = connector.read_batch({
    "objectstructure": "MXWODETAIL",
    "status": "INPRG",
    "startdate": "2024-01-01"
})

# Read Assets
asset_df = connector.read_batch({
    "objectstructure": "MXASSET",
    "status": "OPERATING"
})

# Read ANY module (dynamic schema discovery)
custom_df = connector.read_batch({
    "objectstructure": "MXCUSTOMMODULE",
    "schema_mode": "dynamic"
})
```

## ✨ Features

- **🌐 Universal Module Support** - Works with ALL Maximo modules, not just Work Orders
- **📚 11+ Predefined Schemas** - MXWODETAIL, MXASSET, MXSR, MXPO, MXLOCATION, MXINVENTORY, MXLABOR, and more
- **🔍 Dynamic Schema Discovery** - Automatically infers schema for custom object structures
- **🔌 Universal Compatibility** - Works with Maximo 7.6+ cloud and on-premise
- **⚡ Incremental Loading** - Module-aware watermark fields for efficient updates
- **🎯 Advanced Filtering** - Generic OSLC queries work with any module
- **🔒 Secure Authentication** - Basic auth or API key with SSL certificate support
- **🏗️ LakeFlow Compliant** - Follows Databricks LakeFlow Connect standards
- **🧪 Fully Tested** - Comprehensive test suite with 40+ test cases

## 📋 Prerequisites

- **Python:** 3.9 or higher
- **Apache Spark:** 4.0 or higher (or Databricks Runtime 15.4 LTS+)
- **IBM Maximo:** Version 7.6+ with REST API enabled
- **Credentials:** Valid username/password or API key

## 📦 Installation

### From Source

```bash
git clone https://github.com/drew-triplett_data/lakeflow-connect-maximo.git
cd lakeflow-connect-maximo
pip install -e .
```

### Development Installation

```bash
pip install -e '.[dev]'  # Includes pytest, ruff, black, mypy
```

## 📖 Documentation

### For End Users

See **[sources/maximo/README.md](sources/maximo/README.md)** for:
- Configuration parameters
- Usage examples (outage tracking, maintenance analysis, cost reporting)
- Performance optimization
- Troubleshooting guide
- Security best practices

### For Developers

See **[sources/maximo/maximo_api_doc.md](sources/maximo/maximo_api_doc.md)** for:
- Complete API documentation
- 37-field schema with data types
- OSLC query syntax
- Pagination strategy
- Response formats and error codes
- Known quirks and edge cases

### Example Use Cases

See **[examples/lakeflow_maximo_example.py](examples/lakeflow_maximo_example.py)** for:
- Basic data ingestion
- Outage restoration monitoring
- Preventive maintenance tracking
- Cost analysis
- Delta Lake integration with incremental loading

## 🏗️ Architecture

### LakeFlow Connect Interface

This connector implements the `LakeflowConnectSource` interface:

```python
from sources.interface.lakeflow_connect import LakeflowConnectSource

class MaximoConnector(LakeflowConnectSource):
    def name(self) -> str: ...
    def validate_options(self) -> None: ...
    def get_schema(self) -> StructType: ...
    def read_batch(self, table_options) -> DataFrame: ...
    def read_table_metadata(self, table_options) -> Dict: ...
    def supports_incremental(self) -> bool: ...
    def get_watermark_column(self) -> str: ...
```

### Option Separation

The connector properly separates **connection-level** and **table-level** options:

**Connection Options** (set once):
- `url`, `username`, `password`, `apikey`
- `verify_ssl`, `ssl_cert`, `api_path`, `timeout`

**Table Options** (per read):
- `objectstructure`, `worktype`, `status`, `priority`
- `startdate`, `enddate`, `filter`, `fields`, `pagesize`

### Incremental Ingestion

- **Ingestion Type:** Incremental (append-only)
- **Primary Key:** `wonum` (work order number)
- **Cursor Field:** `reportdate` (timestamp)
- **Strategy:** Query by date range, deduplicate by primary key

## 🎯 Use Cases

### 1. Outage Restoration Dashboard

Track active power outages in real-time:

```python
df = connector.read_batch({
    "worktype": "OUTAGE",
    "status": "INPRG,WAPPR,WSCH",
    "fields": "wonum,description,status,priority,location,crew,reportdate"
})
```

### 2. Preventive Maintenance Compliance

Analyze completed PM work orders:

```python
df = connector.read_batch({
    "worktype": "PM",
    "status": "COMP",
    "startdate": "2024-01-01",
    "enddate": "2024-12-31"
})
```

### 3. Emergency Response Tracking

Monitor high-priority emergency work:

```python
df = connector.read_batch({
    "worktype": "EM",
    "priority": "1,2",
    "status": "INPRG"
})
```

### 4. Cost Analysis

Calculate maintenance spending:

```python
from pyspark.sql.functions import sum, col

df = connector.read_batch()
df.groupBy("worktype").agg(
    sum(col("actlabcost") + col("actmatcost")).alias("total_cost")
).show()
```

## 🔐 Security

### Best Practices

✅ **Use environment variables or secrets:**
```python
import os

options = {
    "url": os.getenv("MAXIMO_URL"),
    "username": os.getenv("MAXIMO_USERNAME"),
    "password": os.getenv("MAXIMO_PASSWORD")
}
```

✅ **Use Databricks secrets:**
```python
options = {
    "url": dbutils.secrets.get(scope="maximo", key="url"),
    "username": dbutils.secrets.get(scope="maximo", key="username"),
    "password": dbutils.secrets.get(scope="maximo", key="password")
}
```

✅ **Enable SSL verification in production:**
```python
options = {
    ...,
    "verify_ssl": "true",  # or provide ssl_cert path
}
```

❌ **Never hardcode credentials in code!**

## 🧪 Testing

### Run All Tests

```bash
pytest tests/ -v
```

### Run Specific Test Suite

```bash
pytest tests/test_lakeflow_connector.py -v
```

### Test Coverage

```bash
pytest tests/ --cov=sources.maximo --cov-report=html
```

### Test Categories

- **Unit Tests:** Validate connector logic without Spark/Maximo
- **Integration Tests:** Test with mock Maximo responses
- **Schema Tests:** Verify 37-field schema structure
- **Filter Tests:** Test OSLC query building
- **Auth Tests:** Test basic auth and API key methods
- **SSL Tests:** Test certificate handling

## 📊 Schema

The connector returns 37 fields per work order:

| Category | Fields |
|----------|--------|
| **Core** | wonum, description, status, worktype, priority |
| **Dates** | reportdate, statusdate, actstart, actfinish, schedstart, schedfinish |
| **Resources** | supervisor, crew, vendor, lead, crewworkgroup |
| **Costs** | actlabcost, actmatcost, acttoolcost, actservcost, estlabcost, estmatcost, actlabhrs, estdur |
| **Asset** | assetnum, location, siteid, orgid |
| **Codes** | failurecode, problemcode, glaccount |
| **IDs** | workorderid, ownergroup, persongroup |
| **Flags** | historyflag, istask |

See [maximo_api_doc.md](sources/maximo/maximo_api_doc.md) for detailed field descriptions.

## 🔧 Configuration Examples

### Cloud Maximo

```python
options = {
    "url": "https://maximo-cloud.ibm.com",
    "username": "admin",
    "password": "password"
}
```

### On-Premise with Self-Signed Certificate

```python
options = {
    "url": "https://on-prem-maximo.company.com",
    "username": "admin",
    "password": "password",
    "verify_ssl": "false"  # Dev/test only!
}
```

### On-Premise with Custom CA Certificate

```python
options = {
    "url": "https://on-prem-maximo.company.com",
    "username": "admin",
    "password": "password",
    "ssl_cert": "/etc/ssl/certs/company-ca.crt"
}
```

### API Key Authentication

```python
options = {
    "url": "https://maximo.company.com",
    "apikey": "your-api-key-here"
}
```

### Legacy Maximo Version

```python
options = {
    "url": "https://old-maximo.company.com",
    "username": "admin",
    "password": "password",
    "api_path": "maximo/oslc"  # Legacy path (no /os)
}
```

## 🚀 Performance Tips

### 1. Use Field Selection
Only fetch fields you need:
```python
{"fields": "wonum,description,status,priority,reportdate"}
```

### 2. Apply Filters
Reduce dataset size:
```python
{"worktype": "OUTAGE", "status": "INPRG", "startdate": "2024-12-01"}
```

### 3. Optimize Page Size
- Small datasets: `pagesize=500`
- Large datasets: `pagesize=1000`
- Slow networks: `pagesize=250`

### 4. Parallel Processing
For very large datasets, partition by date ranges and process in parallel.

## 🛠️ Development

### Project Structure

```
lakeflow-connect-maximo/
├── sources/
│   ├── interface/
│   │   └── lakeflow_connect.py       # LakeFlow interface definition
│   └── maximo/
│       ├── __init__.py
│       ├── connector.py               # Main connector implementation
│       ├── README.md                  # End-user documentation
│       └── maximo_api_doc.md         # API documentation
├── tests/
│   └── test_lakeflow_connector.py    # Comprehensive test suite (25+ tests)
├── examples/
│   └── lakeflow_maximo_example.py    # Usage examples
├── libs/
│   └── utils.py                       # Utility functions
├── pipeline-spec/
│   └── maximo_ingestion.json         # Spark Declarative Pipeline spec
├── pyproject.toml                     # Project metadata & dependencies
└── README.md                          # This file
```

### Code Quality

```bash
# Format code
black sources/ tests/

# Lint code
ruff check sources/ tests/

# Type checking
mypy sources/
```

### Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Make changes and add tests
4. Run tests (`pytest tests/ -v`)
5. Run linters (`ruff check . && black --check .`)
6. Commit changes (`git commit -m 'Add amazing feature'`)
7. Push to branch (`git push origin feature/amazing-feature`)
8. Open a Pull Request

## 📝 Changelog

See [CHANGELOG.md](CHANGELOG.md) for version history.

## 🤝 Support

- **Issues:** [GitHub Issues](https://github.com/drew-triplett_data/lakeflow-connect-maximo/issues)
- **Discussions:** [GitHub Discussions](https://github.com/drew-triplett_data/lakeflow-connect-maximo/discussions)
- **LakeFlow Community:** [LakeFlow Connectors](https://github.com/yyoli-db/lakeflow-community-connectors)

## 📚 References

- [IBM Maximo REST API Documentation](https://www.ibm.com/docs/en/mam/7.6.1?topic=apis-maximo-rest-api)
- [OSLC Query Syntax](https://www.ibm.com/docs/en/mam/7.6.1?topic=oslc-querying-objects)
- [LakeFlow Community Connectors](https://github.com/yyoli-db/lakeflow-community-connectors)
- [Databricks LakeFlow Connect](https://docs.databricks.com/)
- [Apache Spark DataSource API](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataSource.html)

## 📄 License

This project is licensed under the Apache License 2.0 - see the [LICENSE](LICENSE) file for details.

## 👥 Authors

- **Drew Triplett** - *Initial work*

## 🙏 Acknowledgments

- IBM Maximo team for comprehensive REST API documentation
- Databricks team for LakeFlow Connect framework
- LakeFlow community connectors template by [@yyoli-db](https://github.com/yyoli-db)
- PySpark Data Sources template by [@allisonwang-db](https://github.com/allisonwang-db)

---

**Version:** 0.2.0  
**Last Updated:** 2025-12-09  
**Status:** Production Ready ✅
