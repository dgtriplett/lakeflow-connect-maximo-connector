"""
IBM Maximo PySpark Connector

A production-ready PySpark data source for reading work order data from IBM Maximo,
optimized for utility companies managing outage restoration and maintenance operations.

Example usage:
    from pyspark.sql import SparkSession
    from maximo_connector import MaximoDataSource

    spark = SparkSession.builder.appName("maximo").getOrCreate()
    spark.dataSource.register(MaximoDataSource)

    df = spark.read.format("maximo") \\
        .option("maximo.url", "https://your-instance.com") \\
        .option("maximo.username", "user") \\
        .option("maximo.password", "pass") \\
        .load()

For more information, see README.md and documentation at docs/
"""

__version__ = "0.1.0"
__author__ = "Drew Triplett"
__license__ = "Apache-2.0"

from maximo_connector.datasource import MaximoDataSource

__all__ = ["MaximoDataSource"]
