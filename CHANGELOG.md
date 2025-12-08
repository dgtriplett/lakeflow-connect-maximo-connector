# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Initial release of Maximo PySpark Connector
- Support for IBM Maximo REST/OSLC API integration
- Batch data source for reading work orders
- Comprehensive filtering options (worktype, status, priority, date range)
- Support for basic authentication (username/password)
- Support for API key authentication
- Custom field selection
- Configurable page size and timeouts
- Complete test suite with unit and integration tests
- Comprehensive documentation with MkDocs
- Example scripts for common use cases:
  - Outage restoration
  - Preventive maintenance analysis
  - Advanced filtering
  - Databricks integration
  - Cost analysis
  - Streaming (conceptual)
- GitHub Actions CI/CD workflows
- Type hints throughout codebase

### Documentation
- Installation guide
- Quick start guide
- Configuration reference
- Usage examples
- API reference
- Contributing guidelines

## [0.1.0] - 2025-12-08

### Added
- Initial project structure
- Core data source implementation
- Basic examples and documentation

---

## Release Notes

### Version 0.1.0

Initial release of the IBM Maximo PySpark Connector for utility companies.

**Key Features:**
- Direct integration with IBM Maximo REST/OSLC APIs
- Flexible filtering for work orders (type, status, priority, dates)
- Optimized for utility use cases (outage restoration, maintenance)
- Support for both basic auth and API key authentication
- Comprehensive documentation and examples
- Full test coverage

**Requirements:**
- Apache Spark 4.0+
- Python 3.9-3.12
- IBM Maximo 7.6+

**Installation:**
```bash
pip install maximo-pyspark-connector
```

**Quick Start:**
```python
from pyspark.sql import SparkSession
from maximo_connector import MaximoDataSource

spark = SparkSession.builder.appName("maximo").getOrCreate()
spark.dataSource.register(MaximoDataSource)

df = spark.read.format("maximo") \
    .option("maximo.url", "https://your-instance.com") \
    .option("maximo.username", "user") \
    .option("maximo.password", "pass") \
    .load()
```

**Known Limitations:**
- Batch read only (no streaming support yet)
- No write support (read-only)
- Limited to OSLC API (no direct database access)

**Future Roadmap:**
- Streaming support for real-time data
- Write operations for creating/updating work orders
- Support for additional Maximo object types (Assets, Service Requests)
- Performance optimizations with parallel reads
- Delta Lake integration examples

