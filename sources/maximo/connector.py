"""
IBM Maximo Connector for LakeFlow Connect.

This connector enables ingestion of work order data from IBM Maximo
into Databricks using the LakeFlow Connect framework.
"""

from typing import Dict, Any, Optional
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, DoubleType, BooleanType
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
    """
    
    def name(self) -> str:
        """Return the connector name."""
        return "maximo"
    
    def validate_options(self) -> None:
        """Validate required configuration options."""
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
            StructField("workorderid", IntegerType(), True),
            StructField("ownergroup", StringType(), True),
            StructField("persongroup", StringType(), True),
            StructField("lead", StringType(), True),
            StructField("crewworkgroup", StringType(), True),
            StructField("historyflag", BooleanType(), True),
            StructField("istask", BooleanType(), True),
        ])
    
    def read_batch(self) -> DataFrame:
        """
        Read work order data from Maximo in batch mode.
        
        Returns:
            DataFrame with work order data
        """
        # Get configuration
        url = self.options["url"].rstrip("/")
        object_structure = self.options.get("objectstructure", "MXWODETAIL")
        api_path = self.options.get("api_path", "maximo/oslc/os")
        
        # Build API URL
        base_url = f"{url}/{api_path}/{object_structure}"
        
        # Fetch all pages of data
        all_records = []
        page_num = 0
        page_size = int(self.options.get("pagesize", "1000"))
        
        while True:
            records = self._fetch_page(base_url, page_num, page_size)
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
    
    def _fetch_page(self, base_url: str, page_num: int, page_size: int) -> list:
        """Fetch a single page of data from Maximo API."""
        # Build query parameters
        params = self._build_query_params(page_num, page_size)
        
        # Build headers
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        
        if "apikey" in self.options:
            headers["apikey"] = self.options["apikey"]
        
        # Build auth
        auth = None
        if "username" in self.options and "password" in self.options:
            auth = HTTPBasicAuth(self.options["username"], self.options["password"])
        
        # SSL verification
        verify_ssl = self.options.get("verify_ssl", "true").lower() in ("true", "1", "yes")
        verify_param = True
        
        if not verify_ssl:
            verify_param = False
        elif "ssl_cert" in self.options:
            verify_param = self.options["ssl_cert"]
        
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
    
    def _build_query_params(self, page_num: int, page_size: int) -> Dict[str, Any]:
        """Build OSLC query parameters."""
        params = {
            "lean": "1",
            "pageno": str(page_num),
            "pagesize": str(page_size),
        }
        
        # Build WHERE clause
        where_clauses = []
        
        if "filter" in self.options:
            where_clauses.append(f"({self.options['filter']})")
        
        if "worktype" in self.options:
            worktypes = [f"'{wt.strip()}'" for wt in self.options["worktype"].split(",")]
            where_clauses.append(f"worktype in [{','.join(worktypes)}]")
        
        if "status" in self.options:
            statuses = [f"'{s.strip()}'" for s in self.options["status"].split(",")]
            where_clauses.append(f"status in [{','.join(statuses)}]")
        
        if "priority" in self.options:
            priorities = [p.strip() for p in self.options["priority"].split(",")]
            where_clauses.append(f"wopriority in [{','.join(priorities)}]")
        
        if "startdate" in self.options:
            where_clauses.append(f"reportdate>='{self.options['startdate']}T00:00:00'")
        
        if "enddate" in self.options:
            where_clauses.append(f"reportdate<='{self.options['enddate']}T23:59:59'")
        
        if where_clauses:
            params["oslc.where"] = " and ".join(where_clauses)
        
        # Field selection
        if "fields" in self.options:
            field_list = [f.strip() for f in self.options["fields"].split(",")]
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
                elif isinstance(field.dataType, IntegerType):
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
            "version": "0.2.0",
            "supports_cloud": True,
            "supports_on_premise": True,
            "supports_streaming": False,
            "supports_incremental": True,
            "options": {k: "***" if k in ("password", "apikey") else v for k, v in self.options.items()},
        }

