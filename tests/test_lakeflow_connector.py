"""
Tests for Maximo LakeFlow Connect Connector.
"""

import pytest
from pyspark.sql import SparkSession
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
        """Test query parameter building."""
        options = {
            "url": "https://test.maximo.com",
            "username": "test",
            "password": "test",
            "worktype": "OUTAGE",
            "status": "INPRG,WAPPR",
            "priority": "1,2",
        }
        connector = MaximoConnector(spark=spark, options=options)
        
        params = connector._build_query_params(0, 100)
        
        assert params["lean"] == "1"
        assert params["pageno"] == "0"
        assert params["pagesize"] == "100"
        assert "oslc.where" in params
        
        where_clause = params["oslc.where"]
        assert "OUTAGE" in where_clause
        assert "INPRG" in where_clause

