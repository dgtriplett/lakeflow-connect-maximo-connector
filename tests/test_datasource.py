"""
Unit tests for Maximo Data Source.
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
from datetime import datetime

from maximo_connector import MaximoDataSource
from maximo_connector.datasource import MaximoDataSourceReader


class TestMaximoDataSource:
    """Test suite for MaximoDataSource class."""

    def test_name(self):
        """Test that the data source name is correct."""
        ds = MaximoDataSource(spark=None, options={})
        assert ds.name() == "maximo"

    def test_schema_returns_string(self):
        """Test that schema returns a string."""
        ds = MaximoDataSource(spark=None, options={})
        schema = ds.schema()
        assert isinstance(schema, str)
        assert "wonum" in schema
        assert "description" in schema
        assert "status" in schema

    def test_reader_creation(self):
        """Test that reader is created correctly."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "testuser",
            "maximo.password": "testpass",
        }
        ds = MaximoDataSource(spark=None, options=options)
        
        schema = StructType([
            StructField("wonum", StringType()),
            StructField("status", StringType()),
        ])
        
        reader = ds.reader(schema)
        assert isinstance(reader, MaximoDataSourceReader)
        assert reader.maximo_url == "https://test.maximo.com"


class TestMaximoDataSourceReader:
    """Test suite for MaximoDataSourceReader class."""

    def test_init_with_basic_auth(self):
        """Test initialization with username/password."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "testuser",
            "maximo.password": "testpass",
        }
        schema = StructType([StructField("wonum", StringType())])
        
        reader = MaximoDataSourceReader(options, schema)
        
        assert reader.maximo_url == "https://test.maximo.com"
        assert reader.username == "testuser"
        assert reader.password == "testpass"
        assert reader.object_structure == "MXWODETAIL"

    def test_init_with_apikey(self):
        """Test initialization with API key."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.apikey": "test-api-key",
        }
        schema = StructType([StructField("wonum", StringType())])
        
        reader = MaximoDataSourceReader(options, schema)
        
        assert reader.apikey == "test-api-key"

    def test_init_missing_url(self):
        """Test that missing URL raises error."""
        options = {
            "maximo.username": "testuser",
            "maximo.password": "testpass",
        }
        schema = StructType([StructField("wonum", StringType())])
        
        with pytest.raises(ValueError, match="maximo.url is required"):
            MaximoDataSourceReader(options, schema)

    def test_init_missing_auth(self):
        """Test that missing auth raises error."""
        options = {
            "maximo.url": "https://test.maximo.com",
        }
        schema = StructType([StructField("wonum", StringType())])
        
        with pytest.raises(ValueError, match="username.*password.*apikey"):
            MaximoDataSourceReader(options, schema)

    def test_build_query_params_basic(self):
        """Test building basic query parameters."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        params = reader._build_query_params(0)
        
        assert params["lean"] == "1"
        assert params["pageno"] == "0"
        assert params["pagesize"] == "1000"

    def test_build_query_params_with_filters(self):
        """Test building query parameters with filters."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
            "maximo.worktype": "OUTAGE",
            "maximo.status": "INPRG,WAPPR",
            "maximo.priority": "1,2",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        params = reader._build_query_params(0)
        
        assert "oslc.where" in params
        where_clause = params["oslc.where"]
        assert "worktype in ['OUTAGE']" in where_clause
        assert "status in ['INPRG','WAPPR']" in where_clause
        assert "wopriority in [1,2]" in where_clause

    def test_build_query_params_with_date_range(self):
        """Test building query parameters with date range."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
            "maximo.startdate": "2024-01-01",
            "maximo.enddate": "2024-12-31",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        params = reader._build_query_params(0)
        
        assert "oslc.where" in params
        where_clause = params["oslc.where"]
        assert "reportdate>='2024-01-01T00:00:00'" in where_clause
        assert "reportdate<='2024-12-31T23:59:59'" in where_clause

    def test_build_query_params_with_fields(self):
        """Test building query parameters with field selection."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
            "maximo.fields": "wonum,description,status",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        params = reader._build_query_params(0)
        
        assert "oslc.select" in params
        assert params["oslc.select"] == "wonum,description,status"

    def test_parse_datetime_iso_format(self):
        """Test parsing ISO format datetime."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        # Test ISO format with T separator
        dt = reader._parse_datetime("2024-01-15T10:30:00")
        assert isinstance(dt, datetime)
        assert dt.year == 2024
        assert dt.month == 1
        assert dt.day == 15

    def test_parse_datetime_date_only(self):
        """Test parsing date-only format."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        dt = reader._parse_datetime("2024-01-15")
        assert isinstance(dt, datetime)
        assert dt.year == 2024
        assert dt.month == 1
        assert dt.day == 15

    def test_parse_datetime_none(self):
        """Test parsing None returns None."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        dt = reader._parse_datetime(None)
        assert dt is None

    def test_map_record_to_schema(self):
        """Test mapping a Maximo record to schema."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
        }
        schema = StructType([
            StructField("wonum", StringType()),
            StructField("priority", IntegerType()),
            StructField("reportdate", TimestampType()),
        ])
        reader = MaximoDataSourceReader(options, schema)
        
        record = {
            "wonum": "WO12345",
            "priority": "1",
            "reportdate": "2024-01-15T10:30:00",
        }
        
        result = reader._map_record_to_schema(record)
        
        assert result[0] == "WO12345"
        assert result[1] == 1
        assert isinstance(result[2], datetime)

    @patch('maximo_connector.datasource.requests.get')
    def test_fetch_page_success(self, mock_get):
        """Test successful page fetch."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        # Mock response
        mock_response = Mock()
        mock_response.json.return_value = {
            "member": [
                {"wonum": "WO001"},
                {"wonum": "WO002"},
            ]
        }
        mock_response.raise_for_status = Mock()
        mock_get.return_value = mock_response
        
        records = reader._fetch_page(0)
        
        assert len(records) == 2
        assert records[0]["wonum"] == "WO001"
        assert records[1]["wonum"] == "WO002"

    @patch('maximo_connector.datasource.requests.get')
    def test_fetch_page_with_rdfs_member(self, mock_get):
        """Test page fetch with rdfs:member format."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        # Mock response with rdfs:member
        mock_response = Mock()
        mock_response.json.return_value = {
            "rdfs:member": [
                {"wonum": "WO001"},
            ]
        }
        mock_response.raise_for_status = Mock()
        mock_get.return_value = mock_response
        
        records = reader._fetch_page(0)
        
        assert len(records) == 1
        assert records[0]["wonum"] == "WO001"

    @patch('maximo_connector.datasource.requests.get')
    def test_fetch_page_error(self, mock_get):
        """Test page fetch with error."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        # Mock error response
        mock_get.side_effect = Exception("Connection error")
        
        with pytest.raises(RuntimeError, match="Failed to fetch data from Maximo"):
            reader._fetch_page(0)

    def test_build_headers_with_apikey(self):
        """Test header building with API key."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.apikey": "test-key",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        headers = reader._build_headers()
        
        assert headers["apikey"] == "test-key"
        assert headers["Content-Type"] == "application/json"
        assert headers["Accept"] == "application/json"

    def test_build_auth_with_credentials(self):
        """Test auth building with username/password."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "testuser",
            "maximo.password": "testpass",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        auth = reader._build_auth()
        
        assert auth is not None
        assert auth.username == "testuser"
        assert auth.password == "testpass"

    def test_trailing_slash_removed(self):
        """Test that trailing slash is removed from URL."""
        options = {
            "maximo.url": "https://test.maximo.com/",
            "maximo.username": "test",
            "maximo.password": "test",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        assert reader.maximo_url == "https://test.maximo.com"

    def test_custom_object_structure(self):
        """Test custom object structure."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
            "maximo.objectstructure": "CUSTOMWO",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        assert reader.object_structure == "CUSTOMWO"
        assert "CUSTOMWO" in reader.base_api_url

    def test_custom_page_size(self):
        """Test custom page size."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
            "maximo.pagesize": "500",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        assert reader.page_size == 500

    def test_custom_timeout(self):
        """Test custom timeout."""
        options = {
            "maximo.url": "https://test.maximo.com",
            "maximo.username": "test",
            "maximo.password": "test",
            "maximo.timeout": "60",
        }
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        
        assert reader.timeout == 60

