"""IBM Maximo Connector for LakeFlow Connect."""

from sources.maximo.maximo import LakeflowConnect
from sources.maximo.schemas import PREDEFINED_SCHEMAS

__all__ = ["LakeflowConnect", "PREDEFINED_SCHEMAS"]
