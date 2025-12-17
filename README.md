# Lakeflow Community Connector: IBM Maximo

This repository contains the IBM Maximo connector for the Lakeflow Community Connectors project.

## Connector: IBM Maximo

**Location:** `sources/maximo/`

The Maximo connector enables ingestion of data from IBM Maximo into Databricks using the LakeFlow Connect framework.

### Supported Object Structures

- Work Orders (MXWODETAIL)
- Assets (MXASSET)
- Service Requests (MXSR)
- Purchase Orders (MXPO)
- Locations (MXLOCATION)
- Inventory (MXINVENTORY)
- Labor (MXLABOR)
- Work Order Tracking (MXWOTRACK)
- Items (MXITEM)
- Purchase Requisitions (MXPR)

### Features

- ✅ Cloud and on-premise Maximo support
- ✅ SSL certificate handling
- ✅ Predefined schemas for common object structures
- ✅ Incremental loading via CDC
- ✅ Automatic cursor management

### Documentation

See `sources/maximo/README.md` for complete documentation including:
- Connection parameters
- Supported tables and schemas
- Configuration examples
- Troubleshooting guide

### API Documentation

See `sources/maximo/maximo_api_doc.md` for detailed Maximo API documentation.

## Testing

Run tests using pytest:

```bash
pytest sources/maximo/test/test_maximo_lakeflow_connect.py -v
```

## Contributing

This connector is ready to be contributed to the [databrickslabs/lakeflow-community-connectors](https://github.com/databrickslabs/lakeflow-community-connectors) repository.

## License

See LICENSE file for details.
