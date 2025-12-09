"""
Tests for Maximo LakeFlow Connect Connector.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType, LongType, TimestampType, DoubleType, BooleanType
from datetime import datetime
from sources.maximo import MaximoConnector


@pytest.fixture(scope="module")
def spark():
    """Create Spark session for testing."""
    spark = SparkSession.builder \
        .appName("test-maximo-connector") \
        .master("local[2]") \
        .getOrCreate()
    yield spark
    spark.stop()


class TestMaximoConnector:
    """Test suite for MaximoConnector."""
    
    def test_connector_name(self, spark):
        """Test connector name."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        assert connector.name() == "maximo"
    
    def test_validate_options_missing_url(self, spark):
        """Test validation fails without URL."""
        options = {
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        with pytest.raises(ValueError, match="url.*required"):
            connector.validate_options()
    
    def test_validate_options_missing_auth(self, spark):
        """Test validation fails without authentication."""
        options = {
            "url": "https://test.maximo.com",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        with pytest.raises(ValueError, match="Authentication required"):
            connector.validate_options()
    
    def test_validate_options_with_basic_auth(self, spark):
        """Test validation succeeds with basic auth."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        connector.validate_options()  # Should not raise
    
    def test_validate_options_with_api_key(self, spark):
        """Test validation succeeds with API key."""
        options = {
            "url": "https://test.maximo.com",
            "apikey": "test-key",
        }
        connector = MaximoConnector(spark=spark, options=options)
        connector.validate_options()  # Should not raise
    
    def test_get_schema(self, spark):
        """Test schema retrieval."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        schema = connector.get_schema()
        
        assert schema is not None
        assert len(schema.fields) > 0
        
        # Check key fields
        field_names = [f.name for f in schema.fields]
        assert "wonum" in field_names
        assert "status" in field_names
        assert "worktype" in field_names
    
    def test_supports_incremental(self, spark):
        """Test incremental support."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        assert connector.supports_incremental() == True
        assert connector.get_watermark_column() == "reportdate"
    
    def test_get_metadata(self, spark):
        """Test metadata retrieval."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "secret",
            "apikey": "secret-key",
        }
        connector = MaximoConnector(spark=spark, options=options)
        metadata = connector.get_metadata()
        
        assert metadata["source_name"] == "maximo"
        assert metadata["source_type"] == "ibm_maximo"
        assert metadata["supports_cloud"] == True
        assert metadata["supports_on_premise"] == True
        
        # Check that sensitive data is masked
        assert metadata["options"]["password"] == "***"
        assert metadata["options"]["apikey"] == "***"
    
    def test_build_query_params(self, spark):
        """Test query parameter building with table options."""
        connection_options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=connection_options)
        
        table_options = {
            "worktype": "OUTAGE",
            "status": "INPRG,WAPPR",
            "priority": "1,2",
        }
        
        params = connector._build_query_params(0, 100, table_options)
        
        assert params["lean"] == "1"
        assert params["pageno"] == "0"
        assert params["pagesize"] == "100"
        assert "oslc.where" in params
        
        where_clause = params["oslc.where"]
        assert "OUTAGE" in where_clause
        assert "INPRG" in where_clause
    
    def test_read_table_metadata(self, spark):
        """Test read_table_metadata returns correct structure."""
        connection_options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=connection_options)
        
        table_options = {"objectstructure": "MXWODETAIL"}
        metadata = connector.read_table_metadata(table_options)
        
        assert metadata["ingestion_type"] == "incremental"
        assert metadata["primary_keys"] == ["wonum"]
        assert metadata["cursor_field"] == "reportdate"
        assert metadata["object_structure"] == "MXWODETAIL"
    
    def test_connection_vs_table_options(self, spark):
        """Test that connection and table options are properly separated."""
        connection_options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
            "verify_ssl": "false",
            "timeout": "60",
        }
        
        connector = MaximoConnector(spark=spark, options=connection_options)
        
        # Verify connection options
        assert connector.options["url"] == "https://test.maximo.com"
        assert connector.options["username"] == "test"
        assert connector.options["verify_ssl"] == "false"
        
        # Table options should not affect connection
        table_options_1 = {"worktype": "OUTAGE", "status": "INPRG"}
        table_options_2 = {"worktype": "PM", "status": "COMP"}
        
        metadata_1 = connector.read_table_metadata(table_options_1)
        metadata_2 = connector.read_table_metadata(table_options_2)
        
        assert metadata_1["object_structure"] == "MXWODETAIL"
        assert metadata_2["object_structure"] == "MXWODETAIL"
    
    def test_schema_field_types(self, spark):
        """Test that schema has correct field types."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        schema = connector.get_schema()
        
        field_dict = {f.name: f.dataType for f in schema.fields}
        
        # String fields
        assert isinstance(field_dict["wonum"], StringType)
        assert isinstance(field_dict["description"], StringType)
        assert isinstance(field_dict["status"], StringType)
        assert isinstance(field_dict["worktype"], StringType)
        
        # Integer fields
        assert isinstance(field_dict["priority"], IntegerType)
        assert isinstance(field_dict["wopriority"], IntegerType)
        
        # Long field (important fix for large IDs)
        assert isinstance(field_dict["workorderid"], LongType)
        
        # Timestamp fields
        assert isinstance(field_dict["reportdate"], TimestampType)
        assert isinstance(field_dict["statusdate"], TimestampType)
        assert isinstance(field_dict["actstart"], TimestampType)
        
        # Double fields
        assert isinstance(field_dict["actlabcost"], DoubleType)
        assert isinstance(field_dict["actmatcost"], DoubleType)
        assert isinstance(field_dict["estdur"], DoubleType)
        
        # Boolean fields
        assert isinstance(field_dict["historyflag"], BooleanType)
        assert isinstance(field_dict["istask"], BooleanType)
    
    def test_schema_field_count(self, spark):
        """Test that schema has all 37 expected fields."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        schema = connector.get_schema()
        
        assert len(schema.fields) == 37, f"Expected 37 fields, got {len(schema.fields)}"
    
    def test_parse_datetime(self, spark):
        """Test datetime parsing."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        # ISO format with timezone
        dt1 = connector._parse_datetime("2024-01-15T10:30:00+00:00")
        assert isinstance(dt1, datetime)
        assert dt1.year == 2024
        assert dt1.month == 1
        assert dt1.day == 15
        
        # ISO format with Z
        dt2 = connector._parse_datetime("2024-01-15T10:30:00Z")
        assert isinstance(dt2, datetime)
        
        # Date only
        dt3 = connector._parse_datetime("2024-01-15")
        assert isinstance(dt3, datetime)
        
        # None/empty
        assert connector._parse_datetime(None) is None
        assert connector._parse_datetime("") is None
    
    def test_build_headers(self, spark):
        """Test header building with different auth methods."""
        # Basic auth (no apikey in headers)
        options_basic = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector_basic = MaximoConnector(spark=spark, options=options_basic)
        headers_basic = connector_basic._build_headers()
        
        assert headers_basic["Content-Type"] == "application/json"
        assert headers_basic["Accept"] == "application/json"
        assert "apikey" not in headers_basic
        
        # API key auth
        options_apikey = {
            "url": "https://test.maximo.com",
            "apikey": "test-key-123",
        }
        connector_apikey = MaximoConnector(spark=spark, options=options_apikey)
        headers_apikey = connector_apikey._build_headers()
        
        assert headers_apikey["apikey"] == "test-key-123"
    
    def test_build_auth(self, spark):
        """Test authentication building."""
        # Basic auth
        options_basic = {
            "url": "https://test.maximo.com",
            "username": "admin",
            "password": "password123",
        }
        connector_basic = MaximoConnector(spark=spark, options=options_basic)
        auth = connector_basic._build_auth()
        
        assert auth is not None
        assert auth.username == "admin"
        assert auth.password == "password123"
        
        # API key (no auth object)
        options_apikey = {
            "url": "https://test.maximo.com",
            "apikey": "test-key",
        }
        connector_apikey = MaximoConnector(spark=spark, options=options_apikey)
        auth_apikey = connector_apikey._build_auth()
        
        assert auth_apikey is None
    
    def test_ssl_verification_true(self, spark):
        """Test SSL verification when enabled."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
            "verify_ssl": "true",
        }
        connector = MaximoConnector(spark=spark, options=options)
        verify = connector._get_ssl_verification()
        
        assert verify == True
    
    def test_ssl_verification_false(self, spark):
        """Test SSL verification when disabled."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
            "verify_ssl": "false",
        }
        connector = MaximoConnector(spark=spark, options=options)
        verify = connector._get_ssl_verification()
        
        assert verify == False
    
    def test_ssl_verification_custom_cert(self, spark):
        """Test SSL verification with custom certificate."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
            "verify_ssl": "true",
            "ssl_cert": "/path/to/ca-bundle.crt",
        }
        connector = MaximoConnector(spark=spark, options=options)
        verify = connector._get_ssl_verification()
        
        assert verify == "/path/to/ca-bundle.crt"
    
    def test_query_params_with_date_filters(self, spark):
        """Test query parameter building with date filters."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        table_options = {
            "startdate": "2024-01-01",
            "enddate": "2024-12-31",
        }
        
        params = connector._build_query_params(0, 1000, table_options)
        where_clause = params["oslc.where"]
        
        assert "reportdate>='2024-01-01T00:00:00'" in where_clause
        assert "reportdate<='2024-12-31T23:59:59'" in where_clause
    
    def test_query_params_with_field_selection(self, spark):
        """Test query parameter building with field selection."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        table_options = {
            "fields": "wonum,description,status,priority",
        }
        
        params = connector._build_query_params(0, 1000, table_options)
        
        assert params["oslc.select"] == "wonum,description,status,priority"
    
    def test_query_params_with_custom_filter(self, spark):
        """Test query parameter building with custom OSLC filter."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        table_options = {
            "filter": "(actlabcost + actmatcost) > 5000",
        }
        
        params = connector._build_query_params(0, 1000, table_options)
        where_clause = params["oslc.where"]
        
        assert "(actlabcost + actmatcost) > 5000" in where_clause
    
    def test_query_params_combined_filters(self, spark):
        """Test query parameter building with multiple filter types."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        table_options = {
            "worktype": "OUTAGE",
            "status": "INPRG,WAPPR",
            "priority": "1,2",
            "startdate": "2024-01-01",
        }
        
        params = connector._build_query_params(0, 1000, table_options)
        where_clause = params["oslc.where"]
        
        # All conditions should be ANDed together
        assert "worktype in ['OUTAGE']" in where_clause
        assert "status in ['INPRG','WAPPR']" in where_clause
        assert "wopriority in [1,2]" in where_clause
        assert "reportdate>='2024-01-01T00:00:00'" in where_clause
        assert " and " in where_clause
    
    def test_validate_invalid_url_format(self, spark):
        """Test validation fails with invalid URL format."""
        options = {
            "url": "invalid-url-without-protocol",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        with pytest.raises(ValueError, match="Invalid URL format"):
            connector.validate_options()
    
    def test_connection_option_sets(self, spark):
        """Test that connection and table option sets are correctly defined."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        # Check CONNECTION_OPTIONS
        assert "url" in connector.CONNECTION_OPTIONS
        assert "username" in connector.CONNECTION_OPTIONS
        assert "password" in connector.CONNECTION_OPTIONS
        assert "verify_ssl" in connector.CONNECTION_OPTIONS
        assert "ssl_cert" in connector.CONNECTION_OPTIONS
        
        # Check TABLE_OPTIONS
        assert "objectstructure" in connector.TABLE_OPTIONS
        assert "worktype" in connector.TABLE_OPTIONS
        assert "status" in connector.TABLE_OPTIONS
        assert "filter" in connector.TABLE_OPTIONS
        
        # Ensure they don't overlap (good design)
        assert len(connector.CONNECTION_OPTIONS & connector.TABLE_OPTIONS) == 0

