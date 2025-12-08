"""
Pytest configuration and fixtures for Maximo connector tests.
"""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """
    Create a Spark session for testing.
    """
    spark_session = (
        SparkSession.builder
        .appName("maximo-connector-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    
    yield spark_session
    
    spark_session.stop()


@pytest.fixture
def maximo_options():
    """
    Standard Maximo connection options for testing.
    """
    return {
        "maximo.url": "https://test.maximo.com",
        "maximo.username": "testuser",
        "maximo.password": "testpass",
    }


@pytest.fixture
def sample_work_order():
    """
    Sample work order data for testing.
    """
    return {
        "wonum": "WO12345",
        "description": "Test work order",
        "status": "INPRG",
        "statusdate": "2024-01-15T10:30:00",
        "worktype": "OUTAGE",
        "priority": 1,
        "wopriority": 1,
        "location": "MAIN-ST-001",
        "assetnum": "ASSET001",
        "reportdate": "2024-01-15T09:00:00",
        "actstart": "2024-01-15T09:30:00",
        "actfinish": None,
        "schedstart": "2024-01-15T09:00:00",
        "schedfinish": "2024-01-15T17:00:00",
        "supervisor": "JOHN.DOE",
        "crew": "CREW-A",
        "vendor": None,
        "failurecode": "POWER-OUT",
        "problemcode": "EQUIPMENT",
        "estdur": 8.0,
        "actlabcost": 500.0,
        "actmatcost": 1000.0,
        "acttoolcost": 50.0,
        "actservcost": 0.0,
        "actlabhrs": 8.0,
        "estlabcost": 500.0,
        "estmatcost": 1000.0,
        "siteid": "SITE01",
        "orgid": "ORG01",
        "glaccount": "GL-12345",
        "workorderid": 12345,
        "ownergroup": "UTILITY",
        "persongroup": "OPERATIONS",
        "lead": "LEAD-001",
        "crewworkgroup": "FIELDOPS",
        "historyflag": False,
        "istask": False,
    }

