"""
IBM Maximo Source Connector Package.
"""

from sources.maximo.connector import MaximoConnector
from sources.maximo.schemas import PREDEFINED_SCHEMAS

__all__ = ["MaximoConnector", "PREDEFINED_SCHEMAS"]

