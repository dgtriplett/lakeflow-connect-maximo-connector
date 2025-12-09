"""
LakeFlow Connect Interface for Source Connectors.

This interface defines the contract that all source connectors must implement
to work with the LakeFlow Connect framework and Spark Declarative Pipeline.
"""

from abc import ABC, abstractmethod
from typing import Dict, Any, List, Optional
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType


class LakeflowConnectSource(ABC):
    """
    Base interface for LakeFlow Connect source connectors.
    
    All source connectors must implement this interface to be compatible
    with the LakeFlow Connect framework.
    """
    
    def __init__(self, spark, options: Dict[str, Any]):
        """
        Initialize the source connector.
        
        Args:
            spark: SparkSession instance
            options: Configuration options for the connector
        """
        self.spark = spark
        self.options = options
    
    @abstractmethod
    def name(self) -> str:
        """
        Return the name identifier for this source.
        
        Returns:
            String identifier for the source (e.g., "maximo", "salesforce")
        """
        pass
    
    @abstractmethod
    def validate_options(self) -> None:
        """
        Validate that all required options are provided.
        
        Raises:
            ValueError: If required options are missing or invalid
        """
        pass
    
    @abstractmethod
    def get_schema(self) -> StructType:
        """
        Return the schema for the source data.
        
        Returns:
            StructType representing the data schema
        """
        pass
    
    @abstractmethod
    def read_batch(self, table_options: Optional[Dict[str, Any]] = None) -> DataFrame:
        """
        Read data in batch mode.
        
        Args:
            table_options: Optional table-specific options (filters, etc.)
        
        Returns:
            DataFrame containing the source data
        """
        pass
    
    def read_stream(self, table_options: Optional[Dict[str, Any]] = None) -> Optional[DataFrame]:
        """
        Read data in streaming mode (optional).
        
        Args:
            table_options: Optional table-specific options
        
        Returns:
            Streaming DataFrame or None if streaming is not supported
        """
        return None
    
    def read_table_metadata(self, table_options: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Return metadata about the table/data being read.
        
        Args:
            table_options: Optional table-specific options
        
        Returns:
            Dictionary with ingestion_type, primary_keys, cursor_field
        """
        return {
            "ingestion_type": "full",
            "primary_keys": [],
            "cursor_field": None
        }
    
    def get_metadata(self) -> Dict[str, Any]:
        """
        Return metadata about the source and current configuration.
        
        Returns:
            Dictionary containing metadata
        """
        return {
            "source_name": self.name(),
            "options": self.options,
        }
    
    def supports_incremental(self) -> bool:
        """
        Check if the source supports incremental reads.
        
        Returns:
            True if incremental reads are supported
        """
        return False
    
    def get_watermark_column(self) -> Optional[str]:
        """
        Get the column to use for watermarking in streaming/incremental reads.
        
        Returns:
            Column name or None if not applicable
        """
        return None

