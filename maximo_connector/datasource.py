"""
IBM Maximo Data Source implementation for PySpark.
"""

from typing import List, Dict, Any, Iterator, Optional
from pyspark.sql.datasource import DataSource, DataSourceReader
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType,
    DoubleType,
    BooleanType,
)
import requests
from requests.auth import HTTPBasicAuth
import json
from datetime import datetime


class MaximoDataSource(DataSource):
    """
    IBM Maximo Data Source for reading work order data.
    
    This data source connects to IBM Maximo REST/OSLC APIs to retrieve
    work order information for utility companies.
    """

    @classmethod
    def name(cls) -> str:
        """Return the name of this data source."""
        return "maximo"

    def schema(self) -> str:
        """
        Return the schema for Maximo work order data.
        
        This defines the default schema for work order data. Users can
        select specific fields using the maximo.fields option.
        """
        return """
            wonum string,
            description string,
            status string,
            statusdate timestamp,
            worktype string,
            priority int,
            location string,
            assetnum string,
            reportdate timestamp,
            actstart timestamp,
            actfinish timestamp,
            schedstart timestamp,
            schedfinish timestamp,
            wopriority int,
            supervisor string,
            crew string,
            vendor string,
            failurecode string,
            problemcode string,
            estdur double,
            actlabcost double,
            actmatcost double,
            acttoolcost double,
            actservcost double,
            actlabhrs double,
            estlabcost double,
            estmatcost double,
            siteid string,
            orgid string,
            glaccount string,
            workorderid int,
            ownergroup string,
            persongroup string,
            lead string,
            crewworkgroup string,
            historyflag boolean,
            istask boolean
        """

    def reader(self, schema: StructType) -> "MaximoDataSourceReader":
        """Create a reader for this data source."""
        return MaximoDataSourceReader(self.options, schema)


class MaximoDataSourceReader(DataSourceReader):
    """
    Reader implementation for Maximo Data Source.
    
    Handles authentication, API calls, pagination, and data retrieval
    from IBM Maximo.
    """

    def __init__(self, options: Dict[str, str], schema: StructType):
        """
        Initialize the Maximo reader.
        
        Args:
            options: Configuration options from Spark
            schema: Target schema for the data
        """
        self.options = options
        self.schema = schema
        
        # Required options
        self.maximo_url = options.get("maximo.url")
        if not self.maximo_url:
            raise ValueError("maximo.url is required")
        
        # Remove trailing slash
        self.maximo_url = self.maximo_url.rstrip("/")
        
        # Authentication
        self.username = options.get("maximo.username")
        self.password = options.get("maximo.password")
        self.apikey = options.get("maximo.apikey")
        
        if not (self.username and self.password) and not self.apikey:
            raise ValueError("Either maximo.username/maximo.password or maximo.apikey is required")
        
        # Object structure (defaults to work order detail)
        self.object_structure = options.get("maximo.objectstructure", "MXWODETAIL")
        
        # Filtering options
        self.filter = options.get("maximo.filter")
        self.fields = options.get("maximo.fields")
        self.priority = options.get("maximo.priority")
        self.worktype = options.get("maximo.worktype")
        self.status = options.get("maximo.status")
        self.start_date = options.get("maximo.startdate")
        self.end_date = options.get("maximo.enddate")
        
        # API options
        self.page_size = int(options.get("maximo.pagesize", "1000"))
        self.timeout = int(options.get("maximo.timeout", "30"))
        
        # SSL verification (important for on-premise with self-signed certs)
        self.verify_ssl = options.get("maximo.verify_ssl", "true").lower() in ("true", "1", "yes")
        
        # Custom SSL certificate path (for on-premise with custom CA)
        self.ssl_cert = options.get("maximo.ssl_cert")
        
        # API path (allow customization for different Maximo versions)
        self.api_path = options.get("maximo.api_path", "maximo/oslc/os")
        
        # Build the base URL
        self.base_api_url = f"{self.maximo_url}/{self.api_path}/{self.object_structure}"

    def _build_auth(self) -> Optional[HTTPBasicAuth]:
        """Build authentication for requests."""
        if self.username and self.password:
            return HTTPBasicAuth(self.username, self.password)
        return None

    def _build_headers(self) -> Dict[str, str]:
        """Build headers for API requests."""
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        
        if self.apikey:
            headers["apikey"] = self.apikey
        
        return headers

    def _build_query_params(self, page_num: int = 0) -> Dict[str, Any]:
        """
        Build query parameters for the API request.
        
        Args:
            page_num: Page number for pagination (0-indexed)
            
        Returns:
            Dictionary of query parameters
        """
        params = {
            "lean": "1",  # Lean mode for better performance
            "pageno": str(page_num),
            "pagesize": str(self.page_size),
        }
        
        # Build WHERE clause
        where_clauses = []
        
        if self.filter:
            where_clauses.append(f"({self.filter})")
        
        if self.worktype:
            worktypes = [f"'{wt.strip()}'" for wt in self.worktype.split(",")]
            where_clauses.append(f"worktype in [{','.join(worktypes)}]")
        
        if self.status:
            statuses = [f"'{s.strip()}'" for s in self.status.split(",")]
            where_clauses.append(f"status in [{','.join(statuses)}]")
        
        if self.priority:
            priorities = [p.strip() for p in self.priority.split(",")]
            where_clauses.append(f"wopriority in [{','.join(priorities)}]")
        
        if self.start_date:
            where_clauses.append(f"reportdate>='{self.start_date}T00:00:00'")
        
        if self.end_date:
            where_clauses.append(f"reportdate<='{self.end_date}T23:59:59'")
        
        if where_clauses:
            params["oslc.where"] = " and ".join(where_clauses)
        
        # Select specific fields if requested
        if self.fields:
            field_list = [f.strip() for f in self.fields.split(",")]
            params["oslc.select"] = ",".join(field_list)
        
        return params

    def _fetch_page(self, page_num: int) -> List[Dict[str, Any]]:
        """
        Fetch a single page of data from Maximo.
        
        Args:
            page_num: Page number to fetch (0-indexed)
            
        Returns:
            List of work order records
        """
        params = self._build_query_params(page_num)
        headers = self._build_headers()
        auth = self._build_auth()
        
        try:
            # Prepare verify parameter for SSL
            verify_param = True
            if not self.verify_ssl:
                verify_param = False
            elif self.ssl_cert:
                verify_param = self.ssl_cert
            
            response = requests.get(
                self.base_api_url,
                params=params,
                headers=headers,
                auth=auth,
                timeout=self.timeout,
                verify=verify_param,
            )
            response.raise_for_status()
            
            data = response.json()
            
            # Extract member array from OSLC response
            if "member" in data:
                return data["member"]
            elif "rdfs:member" in data:
                return data["rdfs:member"]
            else:
                return []
                
        except requests.exceptions.RequestException as e:
            raise RuntimeError(f"Failed to fetch data from Maximo: {str(e)}")

    def _parse_datetime(self, date_str: Optional[str]) -> Optional[datetime]:
        """
        Parse Maximo datetime string to Python datetime.
        
        Args:
            date_str: Date string from Maximo
            
        Returns:
            Python datetime object or None
        """
        if not date_str:
            return None
        
        try:
            # Maximo typically uses ISO format
            if "T" in date_str:
                # Remove timezone info if present
                date_str = date_str.split("+")[0].split("-")[0] if "+" in date_str or date_str.count("-") > 2 else date_str
                return datetime.fromisoformat(date_str.replace("Z", ""))
            else:
                return datetime.strptime(date_str, "%Y-%m-%d")
        except (ValueError, AttributeError):
            return None

    def _map_record_to_schema(self, record: Dict[str, Any]) -> tuple:
        """
        Map a Maximo record to the target schema.
        
        Args:
            record: Raw record from Maximo API
            
        Returns:
            Tuple of values matching the schema
        """
        values = []
        
        for field in self.schema.fields:
            field_name = field.name
            value = record.get(field_name)
            
            # Type conversion based on schema
            if isinstance(field.dataType, TimestampType):
                value = self._parse_datetime(value)
            elif isinstance(field.dataType, IntegerType):
                try:
                    value = int(value) if value is not None else None
                except (ValueError, TypeError):
                    value = None
            elif isinstance(field.dataType, DoubleType):
                try:
                    value = float(value) if value is not None else None
                except (ValueError, TypeError):
                    value = None
            elif isinstance(field.dataType, BooleanType):
                if isinstance(value, str):
                    value = value.lower() in ("true", "1", "yes", "y")
                elif isinstance(value, int):
                    value = bool(value)
            elif isinstance(field.dataType, StringType):
                value = str(value) if value is not None else None
            
            values.append(value)
        
        return tuple(values)

    def read(self, partition) -> Iterator[tuple]:
        """
        Read data from Maximo.
        
        This method fetches all pages of data and yields records
        as tuples matching the schema.
        
        Args:
            partition: Partition information (unused for batch reads)
            
        Yields:
            Tuples of work order data
        """
        page_num = 0
        
        while True:
            records = self._fetch_page(page_num)
            
            if not records:
                break
            
            for record in records:
                yield self._map_record_to_schema(record)
            
            # Check if we got a full page (if not, we're done)
            if len(records) < self.page_size:
                break
            
            page_num += 1

