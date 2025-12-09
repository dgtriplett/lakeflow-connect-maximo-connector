"""
IBM Maximo Connector for LakeFlow Connect.

This connector enables ingestion of work order data from IBM Maximo
into Databricks using the LakeFlow Connect framework.
"""

from typing import Dict, Any, Optional, List
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, TimestampType, DoubleType, BooleanType
from datetime import datetime
import requests
from requests.auth import HTTPBasicAuth

from sources.interface.lakeflow_connect import LakeflowConnectSource


class MaximoConnector(LakeflowConnectSource):
    """
    IBM Maximo connector for LakeFlow Connect.
    
    Supports:
    - Cloud and on-premise Maximo installations
    - Work order data retrieval
    - Flexible filtering (worktype, status, priority, dates)
    - SSL certificate handling
    - Custom API paths for different versions
    - Multiple object structures (MXWODETAIL, MXASSET, MXSR, etc.)
    
    Connection Options (in __init__):
        - url: Maximo instance URL
        - username, password: Basic authentication
        - apikey: Alternative authentication
        - verify_ssl: SSL verification (true/false)
        - ssl_cert: Path to CA certificate
        - api_path: Custom API path
        - timeout: Request timeout in seconds
    
    Table Options (in read_batch):
        - objectstructure: Object structure name (default: MXWODETAIL)
        - worktype: Work type filter
        - status: Status filter
        - priority: Priority filter
        - startdate, enddate: Date range filters
        - filter: Custom OSLC WHERE clause
        - fields: Field selection
        - pagesize: Page size
    """
    
    # Connection-level options (set once per connector instance)
    CONNECTION_OPTIONS = {
        "url", "username", "password", "apikey", 
        "verify_ssl", "ssl_cert", "api_path", "timeout"
    }
    
    # Table-level options (can vary per table read)
    TABLE_OPTIONS = {
        "objectstructure", "worktype", "status", "priority",
        "startdate", "enddate", "filter", "fields", "pagesize"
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
    
    def get_schema(self) -> StructType:
        """Return the schema for Maximo work order data."""
        return StructType([
            StructField("wonum", StringType(), True),
            StructField("description", StringType(), True),
            StructField("status", StringType(), True),
            StructField("statusdate", TimestampType(), True),
            StructField("worktype", StringType(), True),
            StructField("priority", IntegerType(), True),
            StructField("wopriority", IntegerType(), True),
            StructField("location", StringType(), True),
            StructField("assetnum", StringType(), True),
            StructField("reportdate", TimestampType(), True),
            StructField("actstart", TimestampType(), True),
            StructField("actfinish", TimestampType(), True),
            StructField("schedstart", TimestampType(), True),
            StructField("schedfinish", TimestampType(), True),
            StructField("supervisor", StringType(), True),
            StructField("crew", StringType(), True),
            StructField("vendor", StringType(), True),
            StructField("failurecode", StringType(), True),
            StructField("problemcode", StringType(), True),
            StructField("estdur", DoubleType(), True),
            StructField("actlabcost", DoubleType(), True),
            StructField("actmatcost", DoubleType(), True),
            StructField("acttoolcost", DoubleType(), True),
            StructField("actservcost", DoubleType(), True),
            StructField("actlabhrs", DoubleType(), True),
            StructField("estlabcost", DoubleType(), True),
            StructField("estmatcost", DoubleType(), True),
            StructField("siteid", StringType(), True),
            StructField("orgid", StringType(), True),
            StructField("glaccount", StringType(), True),
            StructField("workorderid", LongType(), True),
            StructField("ownergroup", StringType(), True),
            StructField("persongroup", StringType(), True),
            StructField("lead", StringType(), True),
            StructField("crewworkgroup", StringType(), True),
            StructField("historyflag", BooleanType(), True),
            StructField("istask", BooleanType(), True),
        ])
    
    def read_batch(self, table_options: Optional[Dict[str, Any]] = None) -> DataFrame:
        """
        Read work order data from Maximo in batch mode.
        
        Args:
            table_options: Optional table-specific options for filtering and configuration
                - objectstructure: Object structure name (default: MXWODETAIL)
                - worktype: Filter by work type (e.g., "OUTAGE")
                - status: Filter by status (comma-separated)
                - priority: Filter by priority (comma-separated)
                - startdate: Start date filter (YYYY-MM-DD)
                - enddate: End date filter (YYYY-MM-DD)
                - filter: Custom OSLC WHERE clause
                - fields: Comma-separated field list
                - pagesize: Records per page (default: 1000)
        
        Returns:
            DataFrame with work order data
        """
        # Merge connection and table options
        if table_options is None:
            table_options = {}
        
        # Get configuration from connection options
        url = self.options["url"].rstrip("/")
        api_path = self.options.get("api_path", "maximo/oslc/os")
        
        # Get table-specific configuration
        object_structure = table_options.get("objectstructure", "MXWODETAIL")
        
        # Build API URL
        base_url = f"{url}/{api_path}/{object_structure}"
        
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
            return self.spark.createDataFrame([], self.get_schema())
        
        # Create DataFrame from records
        df = self.spark.createDataFrame(all_records, self.get_schema())
        
        return df
    
    def read_table_metadata(self, table_options: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Return metadata about the table being read.
        
        Args:
            table_options: Optional table-specific options
        
        Returns:
            Dictionary with ingestion type, primary keys, and cursor field
        """
        return {
            "ingestion_type": "incremental",
            "primary_keys": ["wonum"],
            "cursor_field": "reportdate",
            "object_structure": table_options.get("objectstructure", "MXWODETAIL") if table_options else "MXWODETAIL"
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
        
        if "filter" in table_options:
            where_clauses.append(f"({table_options['filter']})")
        
        if "worktype" in table_options:
            worktypes = [f"'{wt.strip()}'" for wt in table_options["worktype"].split(",")]
            where_clauses.append(f"worktype in [{','.join(worktypes)}]")
        
        if "status" in table_options:
            statuses = [f"'{s.strip()}'" for s in table_options["status"].split(",")]
            where_clauses.append(f"status in [{','.join(statuses)}]")
        
        if "priority" in table_options:
            priorities = [p.strip() for p in table_options["priority"].split(",")]
            where_clauses.append(f"wopriority in [{','.join(priorities)}]")
        
        if "startdate" in table_options:
            where_clauses.append(f"reportdate>='{table_options['startdate']}T00:00:00'")
        
        if "enddate" in table_options:
            where_clauses.append(f"reportdate<='{table_options['enddate']}T23:59:59'")
        
        if where_clauses:
            params["oslc.where"] = " and ".join(where_clauses)
        
        # Field selection from table options
        if "fields" in table_options:
            field_list = [f.strip() for f in table_options["fields"].split(",")]
            params["oslc.select"] = ",".join(field_list)
        
        return params
    
    def _parse_records(self, raw_records: list) -> list:
        """Parse raw API records into schema format."""
        parsed_records = []
        
        for record in raw_records:
            parsed_record = {}
            
            for field in self.get_schema().fields:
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
    
    def get_watermark_column(self) -> Optional[str]:
        """Use reportdate for watermarking."""
        return "reportdate"
    
    def get_metadata(self) -> Dict[str, Any]:
        """Return connector metadata."""
        return {
            "source_name": self.name(),
            "source_type": "ibm_maximo",
            "version": "0.2.1",
            "supports_cloud": True,
            "supports_on_premise": True,
            "supports_streaming": False,
            "supports_incremental": True,
            "options": {k: "***" if k in ("password", "apikey") else v for k, v in self.options.items()},
        }

