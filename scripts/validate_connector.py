"""
Simple validation script to verify the connector can be imported and basic functionality works.
This script doesn't require PySpark to be fully configured.
"""

import sys

print("=" * 80)
print("MAXIMO CONNECTOR VALIDATION")
print("=" * 80)

# Test 1: Import the package
print("\n1. Testing package import...")
try:
    from maximo_connector import MaximoDataSource
    from maximo_connector.datasource import MaximoDataSourceReader
    print("   ✅ Successfully imported MaximoDataSource and MaximoDataSourceReader")
except ImportError as e:
    print(f"   ❌ Failed to import: {e}")
    sys.exit(1)

# Test 2: Check class name
print("\n2. Testing data source name...")
try:
    name = MaximoDataSource.name()
    assert name == "maximo", f"Expected 'maximo', got '{name}'"
    print(f"   ✅ Data source name: {name}")
except Exception as e:
    print(f"   ❌ Failed: {e}")
    sys.exit(1)

# Test 3: Check schema
print("\n3. Testing schema...")
try:
    ds = MaximoDataSource(options={})
    schema = ds.schema()
    assert isinstance(schema, str), "Schema should be a string"
    assert "wonum" in schema, "Schema should contain 'wonum'"
    assert "status" in schema, "Schema should contain 'status'"
    print(f"   ✅ Schema contains {len(schema.split(','))} fields")
except Exception as e:
    print(f"   ❌ Failed: {e}")
    sys.exit(1)

# Test 4: Test reader initialization
print("\n4. Testing reader initialization...")
try:
    from pyspark.sql.types import StructType, StructField, StringType
    
    options = {
        "maximo.url": "https://test.maximo.com",
        "maximo.username": "test",
        "maximo.password": "test",
    }
    schema = StructType([StructField("wonum", StringType())])
    
    reader = MaximoDataSourceReader(options, schema)
    assert reader.maximo_url == "https://test.maximo.com"
    assert reader.username == "test"
    assert reader.password == "test"
    assert reader.verify_ssl == True  # Default
    assert reader.api_path == "maximo/oslc/os"  # Default
    print("   ✅ Reader initialized with correct defaults")
except Exception as e:
    print(f"   ❌ Failed: {e}")
    sys.exit(1)

# Test 5: Test SSL options
print("\n5. Testing SSL configuration options...")
try:
    options = {
        "maximo.url": "https://test.maximo.com",
        "maximo.username": "test",
        "maximo.password": "test",
        "maximo.verify_ssl": "false",
        "maximo.ssl_cert": "/path/to/cert.pem",
        "maximo.api_path": "custom/api/path",
    }
    schema = StructType([StructField("wonum", StringType())])
    
    reader = MaximoDataSourceReader(options, schema)
    assert reader.verify_ssl == False, "verify_ssl should be False"
    assert reader.ssl_cert == "/path/to/cert.pem", "ssl_cert path should match"
    assert reader.api_path == "custom/api/path", "api_path should match"
    print("   ✅ SSL options configured correctly")
except Exception as e:
    print(f"   ❌ Failed: {e}")
    sys.exit(1)

# Test 6: Test error handling
print("\n6. Testing error handling...")
try:
    # Missing URL
    try:
        options = {"maximo.username": "test", "maximo.password": "test"}
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        print("   ❌ Should have raised ValueError for missing URL")
        sys.exit(1)
    except ValueError as e:
        if "maximo.url is required" in str(e):
            print("   ✅ Correctly raises error for missing URL")
        else:
            raise
    
    # Missing auth
    try:
        options = {"maximo.url": "https://test.com"}
        schema = StructType([StructField("wonum", StringType())])
        reader = MaximoDataSourceReader(options, schema)
        print("   ❌ Should have raised ValueError for missing auth")
        sys.exit(1)
    except ValueError as e:
        if "username" in str(e) or "password" in str(e) or "apikey" in str(e):
            print("   ✅ Correctly raises error for missing auth")
        else:
            raise
except Exception as e:
    print(f"   ❌ Unexpected error: {e}")
    sys.exit(1)

# Test 7: Test query parameter building
print("\n7. Testing query parameter building...")
try:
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
    assert "oslc.where" in params, "Should have WHERE clause"
    assert "OUTAGE" in params["oslc.where"], "Should filter by worktype"
    assert "INPRG" in params["oslc.where"], "Should filter by status"
    print("   ✅ Query parameters built correctly")
except Exception as e:
    print(f"   ❌ Failed: {e}")
    sys.exit(1)

print("\n" + "=" * 80)
print("✅ ALL VALIDATION TESTS PASSED")
print("=" * 80)
print("\nThe Maximo connector is properly configured and ready to use!")
print("Note: Full integration tests require a real Maximo instance.")
sys.exit(0)

