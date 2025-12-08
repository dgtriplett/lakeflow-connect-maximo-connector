"""
Integration tests for Maximo Data Source.

These tests require a real Maximo instance or mock server.
They are skipped by default unless MAXIMO_INTEGRATION_TEST is set.
"""

import pytest
import os
from pyspark.sql import SparkSession
from maximo_connector import MaximoDataSource


# Skip integration tests unless explicitly enabled
pytestmark = pytest.mark.skipif(
    not os.environ.get("MAXIMO_INTEGRATION_TEST"),
    reason="Integration tests disabled. Set MAXIMO_INTEGRATION_TEST=1 to enable."
)


class TestMaximoIntegration:
    """Integration tests for Maximo connector."""

    @pytest.fixture(scope="class")
    def spark(self):
        """Create Spark session for integration tests."""
        spark = (
            SparkSession.builder
            .appName("maximo-integration-tests")
            .master("local[*]")
            .getOrCreate()
        )
        spark.dataSource.register(MaximoDataSource)
        yield spark
        spark.stop()

    @pytest.fixture(scope="class")
    def maximo_config(self):
        """Get Maximo configuration from environment."""
        return {
            "url": os.environ.get("MAXIMO_URL"),
            "username": os.environ.get("MAXIMO_USERNAME"),
            "password": os.environ.get("MAXIMO_PASSWORD"),
        }

    def test_read_work_orders(self, spark, maximo_config):
        """Test reading work orders from Maximo."""
        df = (
            spark.read.format("maximo")
            .option("maximo.url", maximo_config["url"])
            .option("maximo.username", maximo_config["username"])
            .option("maximo.password", maximo_config["password"])
            .option("maximo.pagesize", "10")
            .load()
        )

        # Verify we can collect data
        count = df.count()
        assert count >= 0, "Should be able to read work orders"

        # Verify schema
        columns = df.columns
        assert "wonum" in columns
        assert "status" in columns
        assert "worktype" in columns

    def test_filter_by_worktype(self, spark, maximo_config):
        """Test filtering by work type."""
        df = (
            spark.read.format("maximo")
            .option("maximo.url", maximo_config["url"])
            .option("maximo.username", maximo_config["username"])
            .option("maximo.password", maximo_config["password"])
            .option("maximo.worktype", "PM")
            .option("maximo.pagesize", "10")
            .load()
        )

        # Verify filtering works
        work_types = df.select("worktype").distinct().collect()
        if len(work_types) > 0:
            assert all(row.worktype == "PM" for row in work_types)

    def test_filter_by_status(self, spark, maximo_config):
        """Test filtering by status."""
        df = (
            spark.read.format("maximo")
            .option("maximo.url", maximo_config["url"])
            .option("maximo.username", maximo_config["username"])
            .option("maximo.password", maximo_config["password"])
            .option("maximo.status", "COMP,CLOSE")
            .option("maximo.pagesize", "10")
            .load()
        )

        # Verify filtering works
        statuses = df.select("status").distinct().collect()
        if len(statuses) > 0:
            assert all(row.status in ["COMP", "CLOSE"] for row in statuses)

    def test_select_specific_fields(self, spark, maximo_config):
        """Test selecting specific fields."""
        df = (
            spark.read.format("maximo")
            .option("maximo.url", maximo_config["url"])
            .option("maximo.username", maximo_config["username"])
            .option("maximo.password", maximo_config["password"])
            .option("maximo.fields", "wonum,status,worktype")
            .option("maximo.pagesize", "10")
            .load()
        )

        # Should work without errors
        count = df.count()
        assert count >= 0

    def test_custom_object_structure(self, spark, maximo_config):
        """Test using custom object structure."""
        df = (
            spark.read.format("maximo")
            .option("maximo.url", maximo_config["url"])
            .option("maximo.username", maximo_config["username"])
            .option("maximo.password", maximo_config["password"])
            .option("maximo.objectstructure", "MXWODETAIL")
            .option("maximo.pagesize", "5")
            .load()
        )

        # Should work without errors
        count = df.count()
        assert count >= 0

