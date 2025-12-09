# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - 2025-12-09

### 🌐 Universal Module Support - MAJOR FEATURE EXPANSION

**BREAKING CHANGE:** `objectstructure` parameter now **required** in `table_options`. Was optional (defaulted to MXWODETAIL) in v0.2.x.

### Added - Multi-Module Capabilities

- **11+ Predefined Schemas** (`sources/maximo/schemas.py`)
  - MXWODETAIL (Work Orders) - 37 fields
  - MXASSET (Assets) - 30 fields
  - MXSR (Service Requests) - 25 fields
  - MXPO (Purchase Orders) - 28 fields
  - MXLOCATION (Locations) - 22 fields
  - MXINVENTORY (Inventory) - 26 fields
  - MXLABOR (Labor) - 20 fields
  - MXWOTRACK (Work Order Tracking) - 15 fields
  - MXITEM (Item Master) - 24 fields
  - MXPR (Purchase Requisitions) - 22 fields
  - MXWO (Work Order alternate) - 37 fields

- **Dynamic Schema Discovery**
  - `create_dynamic_schema()` function infers types from sample records
  - Automatic type detection: Timestamp, Integer, Long, Double, Boolean, String
  - Supports ANY custom object structure in Maximo
  - Schema mode options: 'auto', 'predefined', 'dynamic'

- **Module-Aware Metadata**
  - `_get_primary_date_field()` - Returns appropriate cursor field per module
  - Module-specific primary keys (wonum, assetnum, ticketid, etc.)
  - Module-specific watermark columns
  - `read_table_metadata()` now returns module-specific metadata

- **Enhanced Filtering**
  - Generic status and priority filters work across modules
  - Date range filters use module-appropriate date fields
  - OSLC saved query support (`savedquery` parameter)
  - Sort order support (`orderby` parameter)

### Changed - API & Behavior

- **`get_schema()`** - Now accepts `table_options` parameter
  - Required for module-specific schema resolution
  - Supports schema_mode: 'auto', 'predefined', 'dynamic'

- **`read_batch()`** - objectstructure now required
  - Must specify which module to read from
  - Example: `{"objectstructure": "MXASSET"}`
  - Raises ValueError if objectstructure not provided

- **`get_watermark_column()`** - Now accepts `table_options`
  - Returns module-specific watermark field
  - MXWODETAIL → "reportdate", MXASSET → "changedate", etc.

- **`read_table_metadata()`** - Returns module-specific metadata
  - Primary keys vary by module
  - Cursor fields vary by module
  - Includes object_structure in response

- **Connector metadata** - Now includes:
  - `supports_dynamic_schema`: true
  - `supported_modules`: List of predefined modules

### Removed - Deprecated Features

- **Removed worktype filter from TABLE_OPTIONS**
  - Was work-order specific
  - Use generic `filter` parameter with OSLC query instead
  - Example: `{"filter": "worktype='OUTAGE'"}`

### Migration Guide (v0.2.x → v0.3.0)

**Before (v0.2.x):**
```python
# objectstructure was optional (defaulted to MXWODETAIL)
df = connector.read_batch({"worktype": "OUTAGE", "status": "INPRG"})
```

**After (v0.3.0):**
```python
# objectstructure is REQUIRED
df = connector.read_batch({
    "objectstructure": "MXWODETAIL",
    "filter": "worktype='OUTAGE'",  # Use generic filter
    "status": "INPRG"
})

# Or read from other modules
assets_df = connector.read_batch({
    "objectstructure": "MXASSET",
    "status": "OPERATING"
})
```

### Documentation Updates

- **maximo_api_doc.md** - Expanded to cover all modules
  - Module-specific endpoint examples
  - Schema summary table for all 11+ modules
  - Dynamic schema discovery documentation
  
- **README.md** - Updated feature list
  - Highlights universal module support
  - Shows multi-module quick start examples

- **VIBE_CODING_PROMPT.md** - Updated for multi-module approach
  - Reflects expanded API coverage
  - Updated research log

- **New Examples**
  - `examples/multi_module_example.py` - 13 comprehensive examples
    - Work Orders, Assets, Service Requests, Purchase Orders
    - Locations, Inventory, Labor, Item Master, WO Tracking
    - Dynamic schema discovery
    - Cross-module joins
    - Delta Lake integration

### Tests Added

- **TestMultiModuleSupport** class (15+ new tests)
  - test_predefined_schemas_exist
  - test_schema_for_workorders/assets/service_requests
  - test_metadata_for_different_modules
  - test_watermark_column_varies_by_module
  - test_primary_date_field_mapping
  - test_schema_mode_auto/predefined_error
  - test_read_batch_requires_objectstructure
  - test_connector_metadata_includes_modules

### Performance & Quality

- ✅ 40+ total tests (was 25)
- ✅ Supports 11+ modules out of the box
- ✅ Unlimited custom module support via dynamic discovery
- ✅ Module-aware incremental loading
- ✅ Cross-module analytics capabilities

## [0.2.1] - 2025-12-09

### 🎯 10/10 LakeFlow Template Compliance

**Compliance Improvements:** Addressed all identified gaps from VIBE_CODING_PROMPT review (score 8.5 → 10.0).

### Fixed
- **workorderid Data Type** - Changed from `IntegerType` to `LongType`
  - Prevents overflow for large work order IDs (exceeding 2^31)
  - Correctly handles 64-bit integer values

### Added
- **Formal API Documentation** - `sources/maximo/maximo_api_doc.md`
  - Research log with sources and confidence levels
  - Complete authentication documentation with code examples
  - Detailed endpoint specifications and query parameter reference
  - Full 37-field schema with data types and descriptions
  - Pagination strategy and incremental read strategy
  - Python read path examples (minimal and full pagination)
  - Response format documentation with examples
  - Known quirks and edge cases (10+ documented)
  - Error response examples
  - Request/response examples for common scenarios
- **End-User Documentation** - `sources/maximo/README.md` (completely rewritten)
  - Quick start guide
  - Feature overview with emojis for quick scanning
  - Complete configuration reference (connection vs table options)
  - 8+ usage examples (basic, outage tracking, PM analysis, incremental, etc.)
  - 37-field schema table with categorization
  - Common use cases for utility companies
  - Troubleshooting guide (SSL errors, auth failures, timeout, etc.)
  - Performance optimization tips
  - Work order types and status reference tables
  - Security best practices (secrets, SSL verification, least privilege)
  - Advanced features (metadata inspection, multiple object structures)
  - Support and reference links
- **Enhanced Test Suite** - 25+ comprehensive tests
  - Schema field type validation (StringType, IntegerType, LongType, TimestampType, etc.)
  - 37-field count validation
  - DateTime parsing tests (ISO formats, timezone handling)
  - Header building tests (basic auth vs API key)
  - Authentication object tests
  - SSL verification tests (true, false, custom cert)
  - Query parameter tests (date filters, field selection, custom OSLC, combined filters)
  - Invalid URL format validation
  - Connection vs table option set validation (ensures no overlap)
- **Project-Level README** - `README.md` (completely rewritten)
  - Professional layout with badges and emojis
  - Quick start example
  - Feature highlights
  - Installation instructions
  - Architecture overview (LakeFlow interface, option separation, incremental ingestion)
  - 4 real-world use case examples
  - Security best practices
  - Testing guide (coverage, categories)
  - Schema overview table
  - 5+ configuration examples (cloud, on-premise, API key, legacy)
  - Performance tips
  - Development guide (structure, code quality, contributing)
  - Support and reference links

### Changed
- **MaximoConnector.read_batch()** - Parameter name
  - `options` → `table_options` for clarity
  - Consistent with `read_table_metadata(table_options)`
  - Better separation of connection vs table-level options
- **Schema Definition** - Type precision
  - `workorderid: IntegerType` → `workorderid: LongType`
- **Type Parsing** - Handle both IntegerType and LongType
  - `_parse_records()` now checks for both types

### Documentation
- **Complete API reference** - 500+ lines covering all API details
- **End-user guide** - 350+ lines with examples and troubleshooting
- **Project README** - 300+ lines with architecture and development guide
- **Enhanced test coverage** - From 15 to 25+ tests
- **Clear separation** - API docs for developers, README for end users

### Quality Improvements
- ✅ Proper separation of connection vs table options
- ✅ Formal `read_table_metadata()` method (already existed)
- ✅ Comprehensive API documentation with research log
- ✅ Professional end-user README with examples
- ✅ Enhanced test suite covering all edge cases
- ✅ Schema data type correctness (LongType for large IDs)
- ✅ Better parameter naming (`table_options` instead of `options`)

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
