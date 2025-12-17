# Lakeflow Maximo Community Connector

This documentation describes how to configure and use the **IBM Maximo** Lakeflow community connector to ingest data from IBM Maximo into Databricks.

## Prerequisites

- **IBM Maximo instance**: Access to a Maximo 7.6+ installation (cloud or on-premise)
- **Maximo credentials**: Username and password, or API key
- **REST API enabled**: Maximo OSLC REST API must be accessible
- **Network access**: The environment running the connector must be able to reach the Maximo instance
- **Lakeflow / Databricks environment**: A workspace where you can register a Lakeflow community connector and run ingestion pipelines

## Setup

### Required Connection Parameters

Provide the following **connection-level** options when configuring the connector.

| Name         | Type   | Required | Description                                                          | Example                                |
|--------------|--------|----------|----------------------------------------------------------------------|----------------------------------------|
| `url`        | string | yes      | Maximo instance URL                                                  | `https://maximo.company.com`          |
| `username`   | string | yes*     | Username for authentication (*required with password)                | `maxadmin`                            |
| `password`   | string | yes*     | Password for authentication (*required with username)                | `password123`                         |
| `apikey`     | string | no       | API key for authentication (alternative to username/password)        | `abc123...`                           |
| `verify_ssl` | string | no       | SSL verification ('true' or 'false'), defaults to 'true'            | `true`                                |
| `ssl_cert`   | string | no       | Path to CA certificate file for SSL verification                     | `/path/to/ca-bundle.crt`              |
| `api_path`   | string | no       | Custom API path, defaults to 'maximo/oslc/os'                       | `maximo/oslc/os`                      |
| `timeout`    | string | no       | Request timeout in seconds, defaults to '30'                         | `60`                                  |

*Either `username`+`password` OR `apikey` is required for authentication.

### Obtaining the Required Parameters

- **Maximo URL**: The base URL of your Maximo instance (e.g., `https://maximo.company.com`)
- **Username/Password**: Standard Maximo user credentials with appropriate permissions
- **API Key**: If your Maximo installation supports API key authentication, you can use this instead of username/password
- **SSL Certificate**: For on-premise installations with custom certificates, provide the path to your CA certificate file

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created via the UI:

1. Follow the **Lakeflow Community Connector** UI flow from the **Add Data** page
2. Select **Maximo** as the source
3. Provide the connection parameters listed above
4. Test the connection

The connection can also be created using the standard Unity Catalog API.

## Supported Objects

The Maximo connector exposes the following tables (Maximo object structures):

- `MXWODETAIL` - Work Orders
- `MXASSET` - Assets
- `MXSR` - Service Requests
- `MXPO` - Purchase Orders
- `MXLOCATION` - Locations
- `MXINVENTORY` - Inventory
- `MXLABOR` - Labor
- `MXWOTRACK` - Work Order Tracking
- `MXITEM` - Items
- `MXPR` - Purchase Requisitions

### Object summary, primary keys, and ingestion mode

| Table        | Description                 | Ingestion Type | Primary Key(s)                          | Incremental Cursor |
|--------------|-----------------------------|----------------|-----------------------------------------|--------------------|
| `MXWODETAIL` | Work Orders                 | `cdc`          | `wonum`                                 | `reportdate`       |
| `MXASSET`    | Assets                      | `cdc`          | `assetnum`                              | `changedate`       |
| `MXSR`       | Service Requests            | `cdc`          | `ticketid`                              | `reportdate`       |
| `MXPO`       | Purchase Orders             | `cdc`          | `ponum`                                 | `orderdate`        |
| `MXLOCATION` | Locations                   | `cdc`          | `location`                              | `changedate`       |
| `MXINVENTORY`| Inventory                   | `cdc`          | `itemnum`, `location`, `siteid`         | `changedate`       |
| `MXLABOR`    | Labor                       | `cdc`          | `laborcode`                             | `changedate`       |
| `MXWOTRACK`  | Work Order Tracking         | `append`       | `wonum`, `statusdate`                   | `statusdate`       |
| `MXITEM`     | Items                       | `cdc`          | `itemnum`                               | `changedate`       |
| `MXPR`       | Purchase Requisitions       | `cdc`          | `prnum`                                 | `requesteddate`    |

### Required and optional table options

Table-specific options are passed via the pipeline spec. For the Maximo connector, all filtering is handled internally based on the cursor field, so no additional table options are required.

### Schema highlights

Full schemas are defined by the connector and align with the Maximo OSLC API structure:

- All schemas include standard Maximo fields for the respective object structure
- Date/time fields are represented as strings in ISO 8601 format
- Numeric fields use appropriate types (LongType for IDs, DoubleType for costs/hours)
- Boolean fields represent yes/no or true/false values

The connector uses predefined schemas for known object structures to ensure consistency and performance.

## Data Type Mapping

Maximo JSON fields are mapped to logical types as follows:

| Maximo JSON Type    | Example Fields                      | Connector Logical Type | Notes                                        |
|---------------------|-------------------------------------|------------------------|----------------------------------------------|
| integer             | `priority`, `wopriority`            | integer (IntegerType)  | For small numeric values                     |
| long                | `workorderid`, `ticketid`           | 64-bit integer (LongType) | For all ID fields                         |
| string              | `wonum`, `description`, `status`    | string (StringType)    | Text fields                                  |
| boolean             | `historyflag`, `istask`             | boolean (BooleanType)  | True/false values                            |
| ISO 8601 datetime   | `reportdate`, `changedate`          | timestamp (TimestampType) | Stored as timestamps                      |
| decimal/double      | `actlabcost`, `estdur`              | double (DoubleType)    | Costs, hours, durations                      |
| nullable fields     | `actfinish`, `vendor`               | same as base type + null | Missing values represented as null         |

The connector:
- Prefers `LongType` for all identifier fields
- Uses `DoubleType` for costs and hour calculations
- Represents timestamps in proper timestamp format for downstream processing

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Use the Lakeflow Community Connector UI to copy or reference the Maximo connector source in your workspace.

### Step 2: Configure Your Pipeline

In your pipeline code (e.g., `ingestion_pipeline.py`), configure a `pipeline_spec` that references:

- A **Unity Catalog connection** that uses this Maximo connector
- One or more **tables** to ingest

Example `pipeline_spec` snippet:

```json
{
  "pipeline_spec": {
    "connection_name": "maximo_connection",
    "object": [
      {
        "table": {
          "source_table": "MXWODETAIL"
        }
      },
      {
        "table": {
          "source_table": "MXASSET"
        }
      },
      {
        "table": {
          "source_table": "MXSR"
        }
      }
    ]
  }
}
```

### Step 3: Run and Schedule the Pipeline

Run the pipeline using your standard Lakeflow / Databricks orchestration. For incremental tables:

- On the **first run**, the connector fetches all historical data
- On **subsequent runs**, the connector uses the stored cursor (based on the incremental cursor field) to fetch only new/updated records

#### Best Practices

- **Start with key tables**: Begin with MXWODETAIL (work orders) and MXASSET (assets)
- **Use incremental sync**: The connector automatically handles incremental loading for all CDC tables
- **Monitor data volume**: Work orders and tracking tables can be large in production systems
- **Test connectivity**: Verify SSL settings and authentication before scheduling production runs

#### Troubleshooting

Common issues and how to address them:

- **Authentication failures (`401`/`403`)**:
  - Verify username/password or API key are correct
  - Check that the user has appropriate permissions in Maximo
  - Ensure the account is not locked or expired
  
- **SSL/TLS errors**:
  - For on-premise installations, try setting `verify_ssl` to `false` for testing
  - For production, provide the CA certificate path via `ssl_cert` parameter
  
- **Connection timeout**:
  - Increase the `timeout` parameter (e.g., to `60` or `120`)
  - Check network connectivity between Databricks and Maximo
  - Verify firewall rules allow HTTPS traffic
  
- **404 Not Found**:
  - Verify the `url` parameter is correct
  - Check the `api_path` if using a non-standard Maximo configuration
  - Ensure the OSLC REST API is enabled in Maximo
  
- **Empty result set**:
  - Verify the object structure contains data in Maximo
  - Check user permissions for the specific object structure
  - Review Maximo security groups and data restrictions

## References

- Connector implementation: `sources/maximo/maximo.py`
- Connector API documentation: `sources/maximo/maximo_api_doc.md`
- Official IBM Maximo documentation:
  - Maximo OSLC API: `https://www.ibm.com/docs/en/mam/7.6.1?topic=services-maximo-oslc-apis`
  - Object Structures: `https://www.ibm.com/docs/en/mam/7.6.1?topic=services-object-structures`
