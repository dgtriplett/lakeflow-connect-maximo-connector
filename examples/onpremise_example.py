"""
Example: Connecting to On-Premise Maximo

This example demonstrates how to connect to on-premise Maximo installations,
including handling self-signed certificates and custom configurations.
"""

from pyspark.sql import SparkSession
from maximo_connector import MaximoDataSource
import os

# Create Spark session
spark = SparkSession.builder \
    .appName("On-Premise Maximo Connection") \
    .master("local[*]") \
    .getOrCreate()

# Register the Maximo data source
spark.dataSource.register(MaximoDataSource)

# Configuration for on-premise Maximo
MAXIMO_URL = "https://on-prem-maximo.company.com"
USERNAME = "admin"
PASSWORD = "your_password"

print("=" * 80)
print("ON-PREMISE MAXIMO CONNECTION EXAMPLES")
print("=" * 80)

# Example 1: Development/Testing with self-signed certificate
print("\n1. DEVELOPMENT MODE (Self-signed Certificate - Disable SSL Verification)")
print("   ⚠️  WARNING: Only use this for development/testing!")
print()

try:
    df = spark.read.format("maximo") \
        .option("maximo.url", MAXIMO_URL) \
        .option("maximo.username", USERNAME) \
        .option("maximo.password", PASSWORD) \
        .option("maximo.verify_ssl", "false") \
        .option("maximo.pagesize", "10") \
        .load()
    
    print(f"✅ Successfully connected to on-premise Maximo")
    print(f"   Records retrieved: {df.count()}")
    df.show(5)
    
except Exception as e:
    print(f"❌ Connection failed: {e}")
    print("   Check your URL, credentials, and network connectivity")


# Example 2: Production with custom CA certificate
print("\n2. PRODUCTION MODE (Custom CA Certificate)")
print()

# Path to your company's CA certificate
CA_CERT_PATH = "/etc/ssl/certs/company-ca-bundle.crt"

try:
    df = spark.read.format("maximo") \
        .option("maximo.url", MAXIMO_URL) \
        .option("maximo.username", USERNAME) \
        .option("maximo.password", PASSWORD) \
        .option("maximo.ssl_cert", CA_CERT_PATH) \
        .option("maximo.pagesize", "10") \
        .load()
    
    print(f"✅ Successfully connected using custom CA certificate")
    print(f"   Records retrieved: {df.count()}")
    
except FileNotFoundError:
    print(f"❌ CA certificate not found at: {CA_CERT_PATH}")
    print("   Please update CA_CERT_PATH with the correct path")
except Exception as e:
    print(f"❌ Connection failed: {e}")


# Example 3: Older Maximo version with custom API path
print("\n3. LEGACY MAXIMO (Custom API Path)")
print()

try:
    df = spark.read.format("maximo") \
        .option("maximo.url", "https://legacy-maximo.company.com") \
        .option("maximo.username", USERNAME) \
        .option("maximo.password", PASSWORD) \
        .option("maximo.api_path", "maximo/oslc") \
        .option("maximo.verify_ssl", "false") \
        .option("maximo.pagesize", "10") \
        .load()
    
    print(f"✅ Successfully connected to legacy Maximo")
    print(f"   Using API path: maximo/oslc")
    
except Exception as e:
    print(f"❌ Connection failed: {e}")


# Example 4: Complete on-premise configuration
print("\n4. COMPLETE ON-PREMISE CONFIGURATION")
print()

df = spark.read.format("maximo") \
    .option("maximo.url", MAXIMO_URL) \
    .option("maximo.username", USERNAME) \
    .option("maximo.password", PASSWORD) \
    .option("maximo.objectstructure", "MXWODETAIL") \
    .option("maximo.worktype", "OUTAGE") \
    .option("maximo.status", "INPRG") \
    .option("maximo.verify_ssl", "false") \
    .option("maximo.timeout", "60") \
    .option("maximo.pagesize", "500") \
    .load()

print("Configuration:")
print("  - Object Structure: MXWODETAIL")
print("  - Work Type Filter: OUTAGE")
print("  - Status Filter: INPRG")
print("  - SSL Verification: Disabled")
print("  - Timeout: 60 seconds")
print("  - Page Size: 500")


# Example 5: Using environment variables (recommended for security)
print("\n5. USING ENVIRONMENT VARIABLES (Recommended)")
print()

# Set these environment variables:
# export MAXIMO_URL="https://on-prem-maximo.company.com"
# export MAXIMO_USERNAME="admin"
# export MAXIMO_PASSWORD="your_password"
# export MAXIMO_VERIFY_SSL="false"

maximo_url = os.getenv("MAXIMO_URL")
username = os.getenv("MAXIMO_USERNAME")
password = os.getenv("MAXIMO_PASSWORD")
verify_ssl = os.getenv("MAXIMO_VERIFY_SSL", "true")

if all([maximo_url, username, password]):
    df = spark.read.format("maximo") \
        .option("maximo.url", maximo_url) \
        .option("maximo.username", username) \
        .option("maximo.password", password) \
        .option("maximo.verify_ssl", verify_ssl) \
        .load()
    
    print("✅ Connected using environment variables")
    print(f"   URL: {maximo_url}")
    print(f"   User: {username}")
    print(f"   SSL Verification: {verify_ssl}")
else:
    print("⚠️  Environment variables not set")
    print("   Please set: MAXIMO_URL, MAXIMO_USERNAME, MAXIMO_PASSWORD")


# Cleanup
spark.stop()

print("\n" + "=" * 80)
print("ON-PREMISE CONNECTION EXAMPLES COMPLETE")
print("=" * 80)

print("""
CONFIGURATION TIPS FOR ON-PREMISE MAXIMO:

1. SSL Certificate Issues:
   - Development: Use verify_ssl=false (NOT for production!)
   - Production: Use ssl_cert with your company's CA bundle
   - Get CA cert: Ask your IT/Network team

2. Network Access:
   - Ensure Maximo server is accessible from your machine
   - Check firewall rules (usually port 443 for HTTPS)
   - VPN may be required for external access

3. API Path Variations:
   - Standard: maximo/oslc/os (default)
   - Legacy: maximo/oslc
   - Custom: Check with your Maximo administrator

4. Authentication:
   - Use service accounts for automated jobs
   - Never hardcode passwords - use environment variables
   - Consider using Databricks secrets in production

5. Performance:
   - Start with small pagesize (100-500) to test
   - Increase timeout for slow networks
   - Use specific field selection to reduce data transfer
""")

