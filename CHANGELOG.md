# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2025-12-09

### 🎉 Major Refactoring - LakeFlow Connect Compatible

**BREAKING CHANGES:** Complete refactoring to follow [LakeFlow Community Connectors](https://github.com/yyoli-db/lakeflow-community-connectors) template.

### Added
- **LakeFlow Connect Interface** - `sources/interface/lakeflow_connect.py`
  - Abstract base class for all LakeFlow connectors
  - Standardized methods: `name()`, `validate_options()`, `get_schema()`, `read_batch()`
- **Maximo Connector** - `sources/maximo/connector.py`
  - New implementation following LakeFlow interface
  - Incremental ingestion support with watermark column
  - Enhanced metadata reporting
- **Shared Libraries** - `libs/utils.py`
  - Common utilities for all connectors
  - Environment variable helpers
  - Sensitive data masking
- **Pipeline Specification** - `pipeline-spec/maximo_ingestion.json`
  - Declarative pipeline configuration
  - JSON-based setup for Spark Declarative Pipeline
  - Quality checks and transformations
- **LakeFlow Example** - `examples/lakeflow_maximo_example.py`
  - Complete usage example with new architecture

### Changed
- **Package name**: `maximo-pyspark-connector` → `lakeflow-connect-maximo`
- **Version**: 0.1.0 → 0.2.0
- **Architecture**: PySpark DataSource API → LakeFlow Connect framework
- **Structure**: Follows [yyoli-db/lakeflow-community-connectors](https://github.com/yyoli-db/lakeflow-community-connectors) template

### Removed
- Old `maximo_connector/` package (replaced by `sources/maximo/`)
- Old test files (replaced with LakeFlow-compatible tests)
- Old examples (replaced with LakeFlow example)
- Standalone scripts directory

### Migration Guide

**Old way (v0.1.0):**
```python
from maximo_connector import MaximoDataSource
spark.dataSource.register(MaximoDataSource)
df = spark.read.format("maximo").option(...).load()
```

**New way (v0.2.0):**
```python
from sources.maximo import MaximoConnector
connector = MaximoConnector(spark=spark, options={...})
connector.validate_options()
df = connector.read_batch()
```

## [0.1.0] - 2025-12-08

### Added
- Initial release of Maximo PySpark Connector
- Support for IBM Maximo REST/OSLC API integration
- Batch data source for reading work orders
- Filtering options (worktype, status, priority, date range)
- Basic and API key authentication
- Custom field selection
- On-premise support (SSL verification, custom CA certificates)
- Complete test suite (20+ unit tests)
- Comprehensive documentation
- 8 example scripts for various use cases
- GitHub Actions CI/CD workflows

---

**For LakeFlow Community Connectors template:** https://github.com/yyoli-db/lakeflow-community-connectors

