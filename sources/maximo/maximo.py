"""
IBM Maximo Connector for LakeFlow Connect.

This connector enables ingestion of data from IBM Maximo into Databricks
using the LakeFlow Connect framework.

Supports:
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
"""

import requests
from requests.auth import HTTPBasicAuth
from datetime import datetime
from typing import Iterator, Any
from pyspark.sql.types import StructType

from sources.maximo.schemas import PREDEFINED_SCHEMAS, create_dynamic_schema


class LakeflowConnect:
    """
    IBM Maximo connector for LakeFlow Connect.
    
    Connection Options:
        url: Maximo instance URL (required)
        username: Username for authentication (required with password)
        password: Password for authentication (required with username)
        apikey: API key for authentication (alternative to username/password)
        verify_ssl: SSL verification ('true' or 'false', default: 'true')
        ssl_cert: Path to CA certificate file
        api_path: Custom API path (default: 'maximo/oslc/os')
        timeout: Request timeout in seconds (default: '30')
    
    Table Options:
        # No table-specific options - all filtering done via standard parameters
    """
    
    def __init__(self, options: dict[str, str]) -> None:
        """Initialize Maximo connector with connection options."""
        self.options = options
        
        # Validate required options
        if "url" not in options:
            raise ValueError("'url' is required - Maximo instance URL")
        
        has_basic_auth = "username" in options and "password" in options
        has_api_key = "apikey" in options
        
        if not (has_basic_auth or has_api_key):
            raise ValueError(
                "Authentication required: provide 'username' and 'password', or 'apikey'"
            )
        
        # Validate URL format
        url = options["url"]
        if not url.startswith(("http://", "https://")):
            raise ValueError(f"Invalid URL format: {url}. Must start with http:// or https://")
        
        # Set up session for reuse
        self._session = requests.Session()
        self._session.headers.update(self._build_headers())
        if has_basic_auth:
            self._session.auth = HTTPBasicAuth(options["username"], options["password"])
    
    def list_tables(self) -> list[str]:
        """
        List all supported Maximo object structures (tables).
        
        Returns static list of predefined object structures.
        """
        return [
            "MXWODETAIL",  # Work Orders
            "MXASSET",     # Assets
            "MXSR",        # Service Requests
            "MXPO",        # Purchase Orders
            "MXLOCATION",  # Locations
            "MXINVENTORY", # Inventory
            "MXLABOR",     # Labor
            "MXWOTRACK",   # Work Order Tracking
            "MXITEM",      # Items
            "MXPR",        # Purchase Requisitions
        ]
    
    def get_table_schema(
        self, table_name: str, table_options: dict[str, str]
    ) -> StructType:
        """
        Get schema for the specified Maximo object structure.
        
        Args:
            table_name: Maximo object structure name (e.g., 'MXWODETAIL')
            table_options: Additional options (not used for Maximo)
        
        Returns:
            StructType representing the schema
        """
        if table_name not in self.list_tables():
            raise ValueError(
                f"Unsupported table: {table_name}. "
                f"Supported tables: {', '.join(self.list_tables())}"
            )
        
        # Check if we have predefined schema
        if table_name in PREDEFINED_SCHEMAS:
            return PREDEFINED_SCHEMAS[table_name]
        
        # Fall back to dynamic discovery
        return self._discover_schema(table_name)
    
    def read_table_metadata(
        self, table_name: str, table_options: dict[str, str]
    ) -> dict:
        """
        Get metadata for the specified table.
        
        Args:
            table_name: Maximo object structure name
            table_options: Additional options (not used)
        
        Returns:
            Metadata dictionary with primary_keys, cursor_field, ingestion_type
        """
        if table_name not in self.list_tables():
            raise ValueError(
                f"Unsupported table: {table_name}. "
                f"Supported tables: {', '.join(self.list_tables())}"
            )
        
        # Primary key and cursor field mapping
        metadata_mapping = {
            "MXWODETAIL": {
                "primary_keys": ["wonum"],
                "cursor_field": "reportdate",
                "ingestion_type": "cdc",
            },
            "MXASSET": {
                "primary_keys": ["assetnum"],
                "cursor_field": "changedate",
                "ingestion_type": "cdc",
            },
            "MXSR": {
                "primary_keys": ["ticketid"],
                "cursor_field": "reportdate",
                "ingestion_type": "cdc",
            },
            "MXPO": {
                "primary_keys": ["ponum"],
                "cursor_field": "orderdate",
                "ingestion_type": "cdc",
            },
            "MXLOCATION": {
                "primary_keys": ["location"],
                "cursor_field": "changedate",
                "ingestion_type": "cdc",
            },
            "MXINVENTORY": {
                "primary_keys": ["itemnum", "location", "siteid"],
                "cursor_field": "changedate",
                "ingestion_type": "cdc",
            },
            "MXLABOR": {
                "primary_keys": ["laborcode"],
                "cursor_field": "changedate",
                "ingestion_type": "cdc",
            },
            "MXWOTRACK": {
                "primary_keys": ["wonum", "statusdate"],
                "cursor_field": "statusdate",
                "ingestion_type": "append",
            },
            "MXITEM": {
                "primary_keys": ["itemnum"],
                "cursor_field": "changedate",
                "ingestion_type": "cdc",
            },
            "MXPR": {
                "primary_keys": ["prnum"],
                "cursor_field": "requesteddate",
                "ingestion_type": "cdc",
            },
        }
        
        return metadata_mapping.get(
            table_name,
            {
                "primary_keys": ["id"],
                "cursor_field": "changedate",
                "ingestion_type": "cdc",
            },
        )
    
    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> (Iterator[dict], dict):
        """
        Read records from Maximo object structure.
        
        Args:
            table_name: Maximo object structure name
            start_offset: Starting offset (contains 'cursor' for incremental reads)
            table_options: Additional filter options (not used in base implementation)
        
        Returns:
            Tuple of (iterator of records, end offset)
        """
        if table_name not in self.list_tables():
            raise ValueError(
                f"Unsupported table: {table_name}. "
                f"Supported tables: {', '.join(self.list_tables())}"
            )
        
        # Build API URL
        url = self.options["url"].rstrip("/")
        api_path = self.options.get("api_path", "maximo/oslc/os")
        base_url = f"{url}/{api_path}/{table_name}"
        
        # Get metadata for cursor field
        metadata = self.read_table_metadata(table_name, table_options)
        cursor_field = metadata.get("cursor_field")
        
        # Extract cursor from offset
        cursor = None
        if start_offset and isinstance(start_offset, dict):
            cursor = start_offset.get("cursor")
        
        # Fetch records
        records = []
        max_cursor_value = None
        page_num = 0
        page_size = 1000
        
        while True:
            # Build query parameters
            params = {
                "lean": "1",
                "pageno": str(page_num),
                "pagesize": str(page_size),
            }
            
            # Add cursor filter for incremental reads
            if cursor and cursor_field:
                params["oslc.where"] = f"{cursor_field}>='{cursor}'"
            
            # Make API request
            verify_param = self._get_ssl_verification()
            timeout = int(self.options.get("timeout", "30"))
            
            try:
                response = self._session.get(
                    base_url,
                    params=params,
                    timeout=timeout,
                    verify=verify_param,
                )
                response.raise_for_status()
                
                data = response.json()
                
                # Extract records
                page_records = data.get("member", data.get("rdfs:member", []))
                
                if not page_records:
                    break
                
                # Track max cursor value
                for record in page_records:
                    records.append(record)
                    
                    if cursor_field and cursor_field in record:
                        value = record[cursor_field]
                        if max_cursor_value is None or value > max_cursor_value:
                            max_cursor_value = value
                
                # Check if we got a full page
                if len(page_records) < page_size:
                    break
                
                page_num += 1
                
            except requests.exceptions.RequestException as e:
                raise RuntimeError(f"Failed to fetch data from Maximo: {str(e)}")
        
        # Compute next offset
        next_cursor = max_cursor_value if max_cursor_value else cursor
        next_offset = {"cursor": next_cursor} if next_cursor else {}
        
        # If no new records and we had a start_offset, return same offset
        if not records and start_offset:
            next_offset = start_offset
        
        return iter(records), next_offset
    
    def _build_headers(self) -> dict[str, str]:
        """Build HTTP headers from connection options."""
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        
        if "apikey" in self.options:
            headers["apikey"] = self.options["apikey"]
        
        return headers
    
    def _get_ssl_verification(self):
        """Get SSL verification parameter from connection options."""
        verify_ssl = self.options.get("verify_ssl", "true").lower() in (
            "true",
            "1",
            "yes",
        )
        
        if not verify_ssl:
            return False
        elif "ssl_cert" in self.options:
            return self.options["ssl_cert"]
        else:
            return True
    
    def _discover_schema(self, table_name: str) -> StructType:
        """
        Discover schema dynamically by querying Maximo API.
        
        Fetches a sample record and infers the schema from the response.
        """
        url = self.options["url"].rstrip("/")
        api_path = self.options.get("api_path", "maximo/oslc/os")
        base_url = f"{url}/{api_path}/{table_name}"
        
        verify_param = self._get_ssl_verification()
        timeout = int(self.options.get("timeout", "30"))
        
        # Fetch a single record to infer schema
        params = {
            "lean": "1",
            "pageno": "0",
            "pagesize": "1",
        }
        
        try:
            response = self._session.get(
                base_url,
                params=params,
                timeout=timeout,
                verify=verify_param,
            )
            response.raise_for_status()
            data = response.json()
            
            # Extract first record
            records = data.get("member", data.get("rdfs:member", []))
            if not records:
                raise ValueError(
                    f"Cannot discover schema for '{table_name}': no records found. "
                    f"Ensure the object structure exists and contains data."
                )
            
            # Infer schema from first record
            sample_record = records[0]
            return create_dynamic_schema(sample_record)
            
        except requests.exceptions.RequestException as e:
            raise RuntimeError(
                f"Failed to discover schema for '{table_name}': {str(e)}. "
                f"Check object structure name and connectivity."
            )
