#!/usr/bin/env python3
"""
Quick test script to verify the Maximo connector installation and setup.
This script checks dependencies and provides a basic connection test.
"""

import sys
import importlib.util


def check_dependency(module_name, package_name=None):
    """Check if a Python package is installed."""
    if package_name is None:
        package_name = module_name
    
    spec = importlib.util.find_spec(module_name)
    if spec is None:
        print(f"❌ {package_name} is NOT installed")
        return False
    else:
        print(f"✅ {package_name} is installed")
        return True


def main():
    print("=" * 80)
    print("IBM MAXIMO PYSPARK CONNECTOR - INSTALLATION CHECK")
    print("=" * 80)
    
    all_good = True
    
    # Check Python version
    print("\n🐍 Python Version:")
    py_version = sys.version_info
    print(f"   Python {py_version.major}.{py_version.minor}.{py_version.micro}")
    
    if py_version.major == 3 and 9 <= py_version.minor <= 12:
        print("   ✅ Python version is compatible (3.9-3.12)")
    else:
        print("   ⚠️  Python version should be 3.9-3.12 for best compatibility")
        all_good = False
    
    # Check required dependencies
    print("\n📦 Required Dependencies:")
    all_good &= check_dependency("pyspark", "PySpark")
    all_good &= check_dependency("requests", "Requests")
    
    # Check optional dependencies
    print("\n📦 Optional Dependencies (dev):")
    check_dependency("pytest", "pytest")
    check_dependency("black", "black")
    check_dependency("ruff", "ruff")
    
    # Try to import the connector
    print("\n🔌 Connector Import:")
    try:
        from maximo_connector import MaximoDataSource
        print("✅ MaximoDataSource imported successfully")
        print(f"   Data source name: {MaximoDataSource.name()}")
        all_good &= True
    except ImportError as e:
        print(f"❌ Failed to import MaximoDataSource: {e}")
        print("   Run: pip install -e .")
        all_good = False
    
    # Check PySpark version
    print("\n⚡ PySpark Version:")
    try:
        import pyspark
        version = pyspark.__version__
        print(f"   PySpark {version}")
        
        major, minor = map(int, version.split('.')[:2])
        if major >= 4:
            print("   ✅ PySpark version is compatible (4.0+)")
        else:
            print("   ❌ PySpark 4.0+ is required for Python Data Source API")
            all_good = False
    except Exception as e:
        print(f"   ❌ Error checking PySpark version: {e}")
        all_good = False
    
    # Test Spark session creation
    print("\n🚀 Spark Session Test:")
    try:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder \
            .appName("maximo-test") \
            .master("local[1]") \
            .config("spark.ui.enabled", "false") \
            .getOrCreate()
        
        print("   ✅ Spark session created successfully")
        
        # Try to register the data source
        from maximo_connector import MaximoDataSource
        spark.dataSource.register(MaximoDataSource)
        print("   ✅ Data source registered successfully")
        
        spark.stop()
    except Exception as e:
        print(f"   ❌ Error testing Spark: {e}")
        all_good = False
    
    # Summary
    print("\n" + "=" * 80)
    if all_good:
        print("✅ INSTALLATION CHECK PASSED")
        print("\nNext steps:")
        print("1. Set environment variables for Maximo credentials:")
        print("   export MAXIMO_URL='https://your-instance.com'")
        print("   export MAXIMO_USERNAME='your_username'")
        print("   export MAXIMO_PASSWORD='your_password'")
        print("\n2. Run an example:")
        print("   python3 examples/basic_example.py")
        print("\n3. Run tests:")
        print("   pytest tests/ -v")
    else:
        print("❌ INSTALLATION CHECK FAILED")
        print("\nPlease fix the issues above before proceeding.")
        print("\nInstallation commands:")
        print("  pip install pyspark>=4.0.0")
        print("  pip install -e .")
        print("  pip install -e '.[dev]'  # For development")
    
    print("=" * 80)
    return 0 if all_good else 1


if __name__ == "__main__":
    sys.exit(main())

