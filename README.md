# LakeFlow Connect - IBM Maximo Connector

[![Tests](https://github.com/drew-triplett_data/lakeflow-connect-maximo/workflows/Tests/badge.svg)](https://github.com/drew-triplett_data/lakeflow-connect-maximo/actions)
[![Python 3.9+](https://img.shields.io/badge/python-3.9+-blue.svg)](https://www.python.org/downloads/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

IBM Maximo connector for **Databricks LakeFlow Connect**, built following the [LakeFlow Community Connectors](https://github.com/yyoli-db/lakeflow-community-connectors) template. This connector enables seamless ingestion of work order data from IBM Maximo into Databricks using the Spark Declarative Pipeline architecture.

## 🌟 Features

- ✅ **LakeFlow Connect Compatible** - Follows Databricks LakeFlow Community Connectors template
- ✅ **Spark Declarative Pipeline** - Native SDP integration with JSON specifications
- ✅ **Cloud & On-Premise** - Works with both Maximo SaaS and on-premise installations
- ✅ **Flexible Configuration** - Supports filtering by worktype, status, priority, dates
- ✅ **SSL Support** - Handle self-signed certificates and custom CAs
- ✅ **Incremental Ingestion** - Watermark-based incremental data loading
- ✅ **Production Ready** - Comprehensive error handling and validation

## 📦 Architecture

Following the [LakeFlow Community Connectors](https://github.com/yyoli-db/lakeflow-community-connectors) structure:

```
lakeflow-connect-maximo/
├── sources/
│   ├── interface/           # LakeFlow Connect interface
│   │   └── lakeflow_connect.py
│   └── maximo/             # Maximo-specific implementation
│       ├── connector.py
│       └── __init__.py
├── libs/                   # Shared utilities
│   └── utils.py
├── pipeline-spec/          # Declarative pipeline specs
│   └── maximo_ingestion.json
├── examples/              # Usage examples
└── tests/                 # Test suites
```

## 🚀 Quick Start

### Installation

```bash
pip install -e .
```

### Basic Usage (Python API)

```python
from pyspark.sql import SparkSession
from sources.maximo import MaximoConnector

spark = SparkSession.builder.appName("maximo").getOrCreate()

# Configure connector
options = {
    "url": "https://your-maximo-instance.com",
    "username": "your_username",
    "password": "your_password",
    "worktype": "OUTAGE",
    "status": "INPRG,WAPPR"
}

# Initialize and read
connector = MaximoConnector(spark=spark, options=options)
connector.validate_options()
df = connector.read_batch()

df.show()
```

### Declarative Pipeline (Recommended)

**1. Configure Pipeline Spec** (`pipeline-spec/maximo_ingestion.json`):

```json
{
  "name": "maximo_work_orders_ingestion",
  "pipeline": {
    "source": {
      "type": "maximo",
      "connection": {
        "url": "${maximo.url}",
        "username": "${maximo.username}",
        "password": "${maximo.password}"
      },
      "options": {
        "worktype": "${maximo.worktype|OUTAGE}",
        "status": "${maximo.status|INPRG,WAPPR}"
      }
    },
    "target": {
      "type": "delta",
      "table": "work_orders"
    }
  }
}
```

**2. Set Environment Variables**:

```bash
export MAXIMO_URL="https://your-instance.com"
export MAXIMO_USERNAME="user"
export MAXIMO_PASSWORD="pass"
```

**3. Run Pipeline**:

```bash
spark-submit pipeline/run_pipeline.py --spec maximo_ingestion.json
```

## 📋 Configuration Options

| Option | Description | Required | Default |
|--------|-------------|----------|---------|
| `url` | Maximo instance URL | Yes | - |
| `username` | Username for authentication | Yes* | - |
| `password` | Password for authentication | Yes* | - |
| `apikey` | API key (alternative auth) | Yes* | - |
| `objectstructure` | Maximo object structure | No | `MXWODETAIL` |
| `worktype` | Filter by work type | No | - |
| `status` | Filter by status | No | - |
| `priority` | Filter by priority | No | - |
| `startdate` | Start date (YYYY-MM-DD) | No | - |
| `enddate` | End date (YYYY-MM-DD) | No | - |
| `fields` | Comma-separated field list | No | All fields |
| `pagesize` | API page size | No | `1000` |
| `timeout` | Request timeout (seconds) | No | `30` |
| `verify_ssl` | Verify SSL certificates | No | `true` |
| `ssl_cert` | Custom CA certificate path | No | - |
| `api_path` | Custom API path | No | `maximo/oslc/os` |

*Either username/password or apikey required

## 🏢 On-Premise Support

For on-premise Maximo with self-signed certificates:

```python
options = {
    "url": "https://on-prem-maximo.company.com",
    "username": "admin",
    "password": "password",
    "verify_ssl": "false",  # Dev/test only!
    # OR for production:
    "ssl_cert": "/path/to/company-ca.crt"
}
```

## 💡 Use Cases

### 1. Outage Restoration Dashboard

```python
options = {
    "url": maximo_url,
    "username": username,
    "password": password,
    "worktype": "OUTAGE",
    "status": "INPRG,WAPPR",
    "priority": "1,2"
}

connector = MaximoConnector(spark, options)
df = connector.read_batch()
df.groupBy("priority", "status").count().show()
```

### 2. Preventive Maintenance Analysis

```python
options = {
    "url": maximo_url,
    "username": username,
    "password": password,
    "worktype": "PM",
    "status": "COMP",
    "startdate": "2024-01-01",
    "enddate": "2024-12-31"
}
```

### 3. Incremental Ingestion

```python
connector = MaximoConnector(spark, options)

# Check incremental support
if connector.supports_incremental():
    watermark_col = connector.get_watermark_column()  # "reportdate"
    
    # Use watermark for incremental reads
    df = connector.read_batch()
    latest_date = df.agg({"reportdate": "max"}).collect()[0][0]
    
    # Next run: options["startdate"] = latest_date
```

## 🧪 Testing

```bash
# Unit tests
pytest tests/test_lakeflow_connector.py -v

# Validation (no Maximo needed)
PYTHONPATH=. python scripts/validate_connector.py

# Integration tests (requires Maximo)
export MAXIMO_URL="..."
export MAXIMO_USERNAME="..."
export MAXIMO_PASSWORD="..."
pytest tests/test_integration.py -v
```

## 📚 Documentation

- [LakeFlow Community Connectors](https://github.com/yyoli-db/lakeflow-community-connectors) - Template and framework
- [Examples](examples/) - Complete usage examples
- [Pipeline Specs](pipeline-spec/) - Declarative pipeline configurations
- [IBM Maximo REST API](https://www.ibm.com/docs/en/mam/7.6.1?topic=apis-maximo-rest-api) - API documentation

## 🤝 Contributing

Contributions welcome! This connector follows the [LakeFlow Community Connectors](https://github.com/yyoli-db/lakeflow-community-connectors) guidelines. See [CONTRIBUTING.md](CONTRIBUTING.md).

## 📝 License

Apache License 2.0 - see [LICENSE](LICENSE)

## 🙏 Acknowledgments

- Built following [LakeFlow Community Connectors](https://github.com/yyoli-db/lakeflow-community-connectors) template
- Powered by [PySpark Data Source API](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataSource.html)

---

**Repository:** https://github.com/drew-triplett_data/lakeflow-connect-maximo  
**Compatible with:** Databricks Runtime 15.4 LTS+, Apache Spark 4.0+

