"""
IBM Maximo Connector for LakeFlow Connect.

This connector enables ingestion of data from any IBM Maximo module
into Databricks using the LakeFlow Connect framework.

Supports all Maximo modules including:
- Work Orders (MXWODETAIL, MXWO)
- Assets (MXASSET)
- Locations (MXLOCATION)
- Inventory (MXINVENTORY)
- Service Requests (MXSR)
- Purchase Orders (MXPO)
- Work Order Tracking (MXWOTRACK)
- Labor (MXLABOR)
- And any custom object structure
"""

from typing import Dict, Any, Optional, List
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, TimestampType, DoubleType, BooleanType
from datetime import datetime
import requests
from requests.auth import HTTPBasicAuth

from sources.interface.lakeflow_connect import LakeflowConnectSource
from sources.maximo.schemas import PREDEFINED_SCHEMAS, create_dynamic_schema


class MaximoConnector(LakeflowConnectSource):
    """
    IBM Maximo connector for LakeFlow Connect.
    
    Supports:
    - Cloud and on-premise Maximo installations
    - ANY Maximo module/object structure
    - Dynamic schema discovery
    - Pre-defined schemas for common modules
    - Flexible filtering with OSLC queries
    - SSL certificate handling
    - Custom API paths for different versions
    
    Connection Options (in __init__):
        - url: Maximo instance URL
        - username, password: Basic authentication
        - apikey: Alternative authentication
        - verify_ssl: SSL verification (true/false)
        - ssl_cert: Path to CA certificate
        - api_path: Custom API path
        - timeout: Request timeout in seconds
    
    Table Options (in read_batch):
        - objectstructure: Object structure name (required, e.g., MXWODETAIL, MXASSET, MXSR)
        - filter: Custom OSLC WHERE clause
        - fields: Field selection (comma-separated)
        - pagesize: Page size (default: 1000)
        - orderby: Sort order (OSLC orderBy syntax)
        - savedquery: Saved query name
        - schema_mode: 'predefined', 'dynamic', or 'auto' (default: 'auto')
        
        # Module-specific filters (work with any applicable module):
        - status: Status filter (comma-separated)
        - priority: Priority filter (comma-separated)
        - startdate, enddate: Date range filters (uses primary date field)
    """
    
    # Connection-level options (set once per connector instance)
    CONNECTION_OPTIONS = {
        "url", "username", "password", "apikey", 
        "verify_ssl", "ssl_cert", "api_path", "timeout"
    }
    
    # Table-level options (can vary per table read)
    TABLE_OPTIONS = {
        "objectstructure", "filter", "fields", "pagesize", "orderby", "savedquery",
        "schema_mode", "status", "priority", "startdate", "enddate"
    }
    
    def name(self) -> str:
        """Return the connector name."""
        return "maximo"
    
    def validate_options(self) -> None:
        """Validate required connection options."""
        # Required: URL
        if "url" not in self.options:
            raise ValueError("'url' is required - Maximo instance URL")
        
        # Required: Authentication (username/password OR apikey)
        has_basic_auth = "username" in self.options and "password" in self.options
        has_api_key = "apikey" in self.options
        
        if not (has_basic_auth or has_api_key):
            raise ValueError("Authentication required: provide 'username' and 'password', or 'apikey'")
        
        # Validate URL format
        url = self.options["url"]
        if not url.startswith(("http://", "https://")):
            raise ValueError(f"Invalid URL format: {url}. Must start with http:// or https://")
    
    def get_schema(self, table_options: Optional[Dict[str, Any]] = None) -> StructType:
        """
        Return the schema for Maximo data based on object structure.
        
        Schema resolution order:
        1. If schema_mode='predefined': Use predefined schema
        2. If schema_mode='dynamic': Fetch from Maximo API
        3. If schema_mode='auto' (default): Try predefined first, fall back to dynamic
        
        Args:
            table_options: Optional table options containing objectstructure and schema_mode
        
        Returns:
            StructType for the specified object structure
        """
        if table_options is None:
            table_options = {}
        
        object_structure = table_options.get("objectstructure", "MXWODETAIL")
        schema_mode = table_options.get("schema_mode", "auto")
        
        # Auto mode: Try predefined first
        if schema_mode == "auto":
            if object_structure in PREDEFINED_SCHEMAS:
                return PREDEFINED_SCHEMAS[object_structure]
            else:
                # Fall back to dynamic discovery
                return self._discover_schema(object_structure)
        
        # Predefined mode
        elif schema_mode == "predefined":
            if object_structure not in PREDEFINED_SCHEMAS:
                raise ValueError(
                    f"No predefined schema for '{object_structure}'. "
                    f"Available: {', '.join(PREDEFINED_SCHEMAS.keys())}. "
                    f"Use schema_mode='dynamic' to discover schema from API."
                )
            return PREDEFINED_SCHEMAS[object_structure]
        
        # Dynamic mode
        elif schema_mode == "dynamic":
            return self._discover_schema(object_structure)
        
        else:
            raise ValueError(f"Invalid schema_mode: {schema_mode}. Must be 'auto', 'predefined', or 'dynamic'.")
    
    def _discover_schema(self, object_structure: str) -> StructType:
        """
        Discover schema dynamically by querying Maximo API.
        
        Fetches a sample record and infers the schema from the response.
        """
        url = self.options["url"].rstrip("/")
        api_path = self.options.get("api_path", "maximo/oslc/os")
        base_url = f"{url}/{api_path}/{object_structure}"
        
        headers = self._build_headers()
        auth = self._build_auth()
        verify_param = self._get_ssl_verification()
        timeout = int(self.options.get("timeout", "30"))
        
        # Fetch a single record to infer schema
        params = {
            "lean": "1",
            "pageno": "0",
            "pagesize": "1",
        }
        
        try:
            response = requests.get(
                base_url,
                params=params,
                headers=headers,
                auth=auth,
                timeout=timeout,
                verify=verify_param,
            )
            response.raise_for_status()
            data = response.json()
            
            # Extract first record
            records = data.get("member", data.get("rdfs:member", []))
            if not records:
                raise ValueError(
                    f"Cannot discover schema for '{object_structure}': no records found. "
                    f"Ensure the object structure exists and contains data."
                )
            
            # Infer schema from first record
            sample_record = records[0]
            return create_dynamic_schema(sample_record)
            
        except requests.exceptions.RequestException as e:
            raise RuntimeError(
                f"Failed to discover schema for '{object_structure}': {str(e)}. "
                f"Check object structure name and connectivity."
            )
    
    def read_batch(self, table_options: Optional[Dict[str, Any]] = None) -> DataFrame:
        """
        Read data from any Maximo module in batch mode.
        
        Args:
            table_options: Optional table-specific options for filtering and configuration
                - objectstructure: Object structure name (required, e.g., MXWODETAIL, MXASSET)
                - filter: Custom OSLC WHERE clause
                - fields: Comma-separated field list
                - pagesize: Records per page (default: 1000)
                - orderby: OSLC orderBy clause (e.g., '+reportdate', '-assetnum')
                - savedquery: Name of saved query to use
                - schema_mode: 'auto', 'predefined', or 'dynamic' (default: 'auto')
                
                # Common filters (work with applicable modules):
                - status: Status filter (comma-separated)
                - priority: Priority filter (comma-separated)
                - startdate, enddate: Date range filters
        
        Returns:
            DataFrame with data from specified object structure
        """
        # Merge connection and table options
        if table_options is None:
            table_options = {}
        
        # Validate required parameter
        if "objectstructure" not in table_options:
            raise ValueError(
                "'objectstructure' is required in table_options. "
                "Examples: MXWODETAIL, MXASSET, MXSR, MXLOCATION, MXPO"
            )
        
        # Get configuration from connection options
        url = self.options["url"].rstrip("/")
        api_path = self.options.get("api_path", "maximo/oslc/os")
        
        # Get table-specific configuration
        object_structure = table_options.get("objectstructure")
        
        # Build API URL
        base_url = f"{url}/{api_path}/{object_structure}"
        
        # Get schema for this object structure
        schema = self.get_schema(table_options)
        
        # Fetch all pages of data
        all_records = []
        page_num = 0
        page_size = int(table_options.get("pagesize", "1000"))
        
        while True:
            records = self._fetch_page(base_url, page_num, page_size, table_options)
            if not records:
                break
            
            all_records.extend(records)
            
            if len(records) < page_size:
                break
            
            page_num += 1
        
        # Convert to DataFrame
        if not all_records:
            # Return empty DataFrame with schema
            return self.spark.createDataFrame([], schema)
        
        # Parse records according to schema
        parsed_records = self._parse_records(all_records, schema)
        
        # Create DataFrame from records
        df = self.spark.createDataFrame(parsed_records, schema)
        
        return df
    
    def read_table_metadata(self, table_options: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Return metadata about the table being read.
        
        Args:
            table_options: Optional table-specific options
        
        Returns:
            Dictionary with ingestion type, primary keys, and cursor field
        """
        if table_options is None:
            table_options = {}
        
        object_structure = table_options.get("objectstructure", "MXWODETAIL")
        
        # Primary key mapping for common object structures
        primary_key_mapping = {
            "MXWODETAIL": ["wonum"],
            "MXWO": ["wonum"],
            "MXASSET": ["assetnum"],
            "MXSR": ["ticketid"],
            "MXPO": ["ponum"],
            "MXPR": ["prnum"],
            "MXINVENTORY": ["itemnum", "location", "siteid"],
            "MXLOCATION": ["location"],
            "MXLABOR": ["laborcode"],
            "MXWOTRACK": ["wonum", "statusdate"],
            "MXITEM": ["itemnum"],
            "MXACTIVITY": ["activityid"],
        }
        
        cursor_field = self._get_primary_date_field(object_structure)
        primary_keys = primary_key_mapping.get(object_structure, ["id"])
        
        return {
            "ingestion_type": "incremental",
            "primary_keys": primary_keys,
            "cursor_field": cursor_field,
            "object_structure": object_structure
        }
    
    def _fetch_page(self, base_url: str, page_num: int, page_size: int, table_options: Dict[str, Any]) -> list:
        """Fetch a single page of data from Maximo API."""
        # Build query parameters using table options
        params = self._build_query_params(page_num, page_size, table_options)
        
        # Build headers (from connection options)
        headers = self._build_headers()
        
        # Build auth (from connection options)
        auth = self._build_auth()
        
        # SSL verification (from connection options)
        verify_param = self._get_ssl_verification()
        
        # Make request
        timeout = int(self.options.get("timeout", "30"))
        
        try:
            response = requests.get(
                base_url,
                params=params,
                headers=headers,
                auth=auth,
                timeout=timeout,
                verify=verify_param,
            )
            response.raise_for_status()
            
            data = response.json()
            
            # Extract records
            if "member" in data:
                return self._parse_records(data["member"])
            elif "rdfs:member" in data:
                return self._parse_records(data["rdfs:member"])
            else:
                return []
        
        except requests.exceptions.RequestException as e:
            raise RuntimeError(f"Failed to fetch data from Maximo: {str(e)}")
    
    def _build_headers(self) -> Dict[str, str]:
        """Build HTTP headers from connection options."""
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        
        if "apikey" in self.options:
            headers["apikey"] = self.options["apikey"]
        
        return headers
    
    def _build_auth(self) -> Optional[HTTPBasicAuth]:
        """Build authentication from connection options."""
        if "username" in self.options and "password" in self.options:
            return HTTPBasicAuth(self.options["username"], self.options["password"])
        return None
    
    def _get_ssl_verification(self):
        """Get SSL verification parameter from connection options."""
        verify_ssl = self.options.get("verify_ssl", "true").lower() in ("true", "1", "yes")
        
        if not verify_ssl:
            return False
        elif "ssl_cert" in self.options:
            return self.options["ssl_cert"]
        else:
            return True
    
    def _build_query_params(self, page_num: int, page_size: int, table_options: Dict[str, Any]) -> Dict[str, Any]:
        """Build OSLC query parameters from table options."""
        params = {
            "lean": "1",
            "pageno": str(page_num),
            "pagesize": str(page_size),
        }
        
        # Build WHERE clause from table options
        where_clauses = []
        
        # Custom filter (highest priority - user-specified)
        if "filter" in table_options:
            where_clauses.append(f"({table_options['filter']})")
        
        # Status filter (works with most modules)
        if "status" in table_options:
            statuses = [f"'{s.strip()}'" for s in table_options["status"].split(",")]
            where_clauses.append(f"status in [{','.join(statuses)}]")
        
        # Priority filter (works with WO, SR, etc.)
        if "priority" in table_options:
            priorities = [p.strip() for p in table_options["priority"].split(",")]
            # Try wopriority first (WO), fall back to priority (SR)
            where_clauses.append(f"(wopriority in [{','.join(priorities)}] or priority in [{','.join(priorities)}])")
        
        # Date range filters (uses common date fields)
        if "startdate" in table_options or "enddate" in table_options:
            date_field = self._get_primary_date_field(table_options.get("objectstructure", "MXWODETAIL"))
            
            if "startdate" in table_options:
                where_clauses.append(f"{date_field}>='{table_options['startdate']}T00:00:00'")
            
            if "enddate" in table_options:
                where_clauses.append(f"{date_field}<='{table_options['enddate']}T23:59:59'")
        
        if where_clauses:
            params["oslc.where"] = " and ".join(where_clauses)
        
        # Field selection from table options
        if "fields" in table_options:
            field_list = [f.strip() for f in table_options["fields"].split(",")]
            params["oslc.select"] = ",".join(field_list)
        
        # Sort order
        if "orderby" in table_options:
            params["oslc.orderBy"] = table_options["orderby"]
        
        # Saved query
        if "savedquery" in table_options:
            params["savedQuery"] = table_options["savedquery"]
        
        return params
    
    def _get_primary_date_field(self, object_structure: str) -> str:
        """
        Get the primary date field for filtering based on object structure.
        
        Returns the most appropriate date field for incremental loading.
        """
        date_field_mapping = {
            "MXWODETAIL": "reportdate",
            "MXWO": "reportdate",
            "MXASSET": "changedate",
            "MXSR": "reportdate",
            "MXPO": "orderdate",
            "MXPR": "requesteddate",
            "MXINVENTORY": "changedate",
            "MXLOCATION": "changedate",
            "MXLABOR": "changedate",
            "MXWOTRACK": "statusdate",
            "MXITEM": "changedate",
            "MXACTIVITY": "schedstart",
        }
        
        return date_field_mapping.get(object_structure, "changedate")
    
    def _parse_records(self, raw_records: list, schema: StructType) -> list:
        """Parse raw API records into schema format."""
        parsed_records = []
        
        for record in raw_records:
            parsed_record = {}
            
            for field in schema.fields:
                field_name = field.name
                value = record.get(field_name)
                
                # Type conversion
                if isinstance(field.dataType, TimestampType):
                    parsed_record[field_name] = self._parse_datetime(value)
                elif isinstance(field.dataType, (IntegerType, LongType)):
                    try:
                        parsed_record[field_name] = int(value) if value is not None else None
                    except (ValueError, TypeError):
                        parsed_record[field_name] = None
                elif isinstance(field.dataType, DoubleType):
                    try:
                        parsed_record[field_name] = float(value) if value is not None else None
                    except (ValueError, TypeError):
                        parsed_record[field_name] = None
                elif isinstance(field.dataType, BooleanType):
                    if isinstance(value, str):
                        parsed_record[field_name] = value.lower() in ("true", "1", "yes", "y")
                    elif isinstance(value, int):
                        parsed_record[field_name] = bool(value)
                    else:
                        parsed_record[field_name] = bool(value) if value is not None else None
                else:
                    parsed_record[field_name] = str(value) if value is not None else None
            
            parsed_records.append(parsed_record)
        
        return parsed_records
    
    def _parse_datetime(self, date_str: Optional[str]) -> Optional[datetime]:
        """Parse Maximo datetime string."""
        if not date_str:
            return None
        
        try:
            if "T" in date_str:
                date_str = date_str.split("+")[0].split("Z")[0]
                return datetime.fromisoformat(date_str)
            else:
                return datetime.strptime(date_str, "%Y-%m-%d")
        except (ValueError, AttributeError):
            return None
    
    def supports_incremental(self) -> bool:
        """Maximo supports incremental reads via date filtering."""
        return True
    
    def get_watermark_column(self, table_options: Optional[Dict[str, Any]] = None) -> Optional[str]:
        """Get the watermark column for the specified object structure."""
        if table_options is None:
            table_options = {}
        
        object_structure = table_options.get("objectstructure", "MXWODETAIL")
        return self._get_primary_date_field(object_structure)
    
    def get_metadata(self) -> Dict[str, Any]:
        """Return connector metadata."""
        return {
            "source_name": self.name(),
            "source_type": "ibm_maximo",
            "version": "0.3.0",
            "supports_cloud": True,
            "supports_on_premise": True,
            "supports_streaming": False,
            "supports_incremental": True,
            "supports_dynamic_schema": True,
            "supported_modules": list(PREDEFINED_SCHEMAS.keys()),
            "options": {k: "***" if k in ("password", "apikey") else v for k, v in self.options.items()},
        }

