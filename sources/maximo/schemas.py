"""
Pre-defined schemas for common Maximo object structures.

This module contains field definitions for the most commonly used
Maximo modules, plus a function for dynamic schema discovery.
"""

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, TimestampType, DoubleType, BooleanType
from typing import Dict, Any


# Work Order Detail (MXWODETAIL) - 37 fields
WORKORDER_SCHEMA = StructType([
    StructField("wonum", StringType(), True),
    StructField("description", StringType(), True),
    StructField("status", StringType(), True),
    StructField("statusdate", TimestampType(), True),
    StructField("worktype", StringType(), True),
    StructField("priority", IntegerType(), True),
    StructField("wopriority", IntegerType(), True),
    StructField("location", StringType(), True),
    StructField("assetnum", StringType(), True),
    StructField("reportdate", TimestampType(), True),
    StructField("actstart", TimestampType(), True),
    StructField("actfinish", TimestampType(), True),
    StructField("schedstart", TimestampType(), True),
    StructField("schedfinish", TimestampType(), True),
    StructField("supervisor", StringType(), True),
    StructField("crew", StringType(), True),
    StructField("vendor", StringType(), True),
    StructField("failurecode", StringType(), True),
    StructField("problemcode", StringType(), True),
    StructField("estdur", DoubleType(), True),
    StructField("actlabcost", DoubleType(), True),
    StructField("actmatcost", DoubleType(), True),
    StructField("acttoolcost", DoubleType(), True),
    StructField("actservcost", DoubleType(), True),
    StructField("actlabhrs", DoubleType(), True),
    StructField("estlabcost", DoubleType(), True),
    StructField("estmatcost", DoubleType(), True),
    StructField("siteid", StringType(), True),
    StructField("orgid", StringType(), True),
    StructField("glaccount", StringType(), True),
    StructField("workorderid", LongType(), True),
    StructField("ownergroup", StringType(), True),
    StructField("persongroup", StringType(), True),
    StructField("lead", StringType(), True),
    StructField("crewworkgroup", StringType(), True),
    StructField("historyflag", BooleanType(), True),
    StructField("istask", BooleanType(), True),
])

# Asset (MXASSET) - 30 fields
ASSET_SCHEMA = StructType([
    StructField("assetnum", StringType(), True),
    StructField("description", StringType(), True),
    StructField("status", StringType(), True),
    StructField("statusdate", TimestampType(), True),
    StructField("assettype", StringType(), True),
    StructField("location", StringType(), True),
    StructField("parent", StringType(), True),
    StructField("serialnum", StringType(), True),
    StructField("itemnum", StringType(), True),
    StructField("siteid", StringType(), True),
    StructField("orgid", StringType(), True),
    StructField("manufacturer", StringType(), True),
    StructField("vendor", StringType(), True),
    StructField("model", StringType(), True),
    StructField("calnum", StringType(), True),
    StructField("priority", IntegerType(), True),
    StructField("replacecost", DoubleType(), True),
    StructField("purchaseprice", DoubleType(), True),
    StructField("installdate", TimestampType(), True),
    StructField("warrantyexpdate", TimestampType(), True),
    StructField("changedate", TimestampType(), True),
    StructField("changeby", StringType(), True),
    StructField("budgetcost", DoubleType(), True),
    StructField("ytdcost", DoubleType(), True),
    StructField("lifecyclecost", DoubleType(), True),
    StructField("isrunning", BooleanType(), True),
    StructField("moved", BooleanType(), True),
    StructField("islinear", BooleanType(), True),
    StructField("assetid", LongType(), True),
    StructField("totdowntime", DoubleType(), True),
])

# Service Request (MXSR) - 25 fields
SERVICE_REQUEST_SCHEMA = StructType([
    StructField("ticketid", StringType(), True),
    StructField("description", StringType(), True),
    StructField("status", StringType(), True),
    StructField("statusdate", TimestampType(), True),
    StructField("reportedby", StringType(), True),
    StructField("reportdate", TimestampType(), True),
    StructField("affectedperson", StringType(), True),
    StructField("affectedphone", StringType(), True),
    StructField("affectedemail", StringType(), True),
    StructField("assetnum", StringType(), True),
    StructField("location", StringType(), True),
    StructField("siteid", StringType(), True),
    StructField("orgid", StringType(), True),
    StructField("owner", StringType(), True),
    StructField("ownergroup", StringType(), True),
    StructField("reportedpriority", IntegerType(), True),
    StructField("classstructureid", StringType(), True),
    StructField("class", StringType(), True),
    StructField("changedate", TimestampType(), True),
    StructField("changeby", StringType(), True),
    StructField("ticketuid", LongType(), True),
    StructField("targetstart", TimestampType(), True),
    StructField("targetfinish", TimestampType(), True),
    StructField("actualpriority", IntegerType(), True),
    StructField("internalpriority", IntegerType(), True),
])

# Purchase Order (MXPO) - 28 fields
PURCHASE_ORDER_SCHEMA = StructType([
    StructField("ponum", StringType(), True),
    StructField("description", StringType(), True),
    StructField("status", StringType(), True),
    StructField("statusdate", TimestampType(), True),
    StructField("orderdate", TimestampType(), True),
    StructField("requireddate", TimestampType(), True),
    StructField("vendor", StringType(), True),
    StructField("siteid", StringType(), True),
    StructField("orgid", StringType(), True),
    StructField("storeloc", StringType(), True),
    StructField("shipto", StringType(), True),
    StructField("billto", StringType(), True),
    StructField("fob", StringType(), True),
    StructField("freight", DoubleType(), True),
    StructField("freightterms", StringType(), True),
    StructField("paymentterms", StringType(), True),
    StructField("shipvia", StringType(), True),
    StructField("totalcost", DoubleType(), True),
    StructField("pretaxtotal", DoubleType(), True),
    StructField("totaltax1", DoubleType(), True),
    StructField("totaltax2", DoubleType(), True),
    StructField("currencycode", StringType(), True),
    StructField("exchangerate", DoubleType(), True),
    StructField("priority", IntegerType(), True),
    StructField("purchaseagent", StringType(), True),
    StructField("supervisor", StringType(), True),
    StructField("poid", LongType(), True),
    StructField("changedate", TimestampType(), True),
])

# Location (MXLOCATION) - 22 fields
LOCATION_SCHEMA = StructType([
    StructField("location", StringType(), True),
    StructField("description", StringType(), True),
    StructField("status", StringType(), True),
    StructField("statusdate", TimestampType(), True),
    StructField("type", StringType(), True),
    StructField("parent", StringType(), True),
    StructField("siteid", StringType(), True),
    StructField("orgid", StringType(), True),
    StructField("glaccount", StringType(), True),
    StructField("failurecode", StringType(), True),
    StructField("locpriority", IntegerType(), True),
    StructField("locationsid", LongType(), True),
    StructField("changedate", TimestampType(), True),
    StructField("changeby", StringType(), True),
    StructField("locoper", StringType(), True),
    StructField("loccrew", StringType(), True),
    StructField("locshift", StringType(), True),
    StructField("locationdesc", StringType(), True),
    StructField("active", BooleanType(), True),
    StructField("calnum", StringType(), True),
    StructField("disabled", BooleanType(), True),
    StructField("locationsid_collectionref", StringType(), True),
])

# Inventory (MXINVENTORY) - 26 fields
INVENTORY_SCHEMA = StructType([
    StructField("itemnum", StringType(), True),
    StructField("location", StringType(), True),
    StructField("siteid", StringType(), True),
    StructField("description", StringType(), True),
    StructField("status", StringType(), True),
    StructField("statusdate", TimestampType(), True),
    StructField("curbal", DoubleType(), True),
    StructField("physcnt", DoubleType(), True),
    StructField("physcntdate", TimestampType(), True),
    StructField("avgcost", DoubleType(), True),
    StructField("lastcost", DoubleType(), True),
    StructField("stdcost", DoubleType(), True),
    StructField("reorder", DoubleType(), True),
    StructField("minlevel", DoubleType(), True),
    StructField("maxlevel", DoubleType(), True),
    StructField("orderqty", DoubleType(), True),
    StructField("leadtime", DoubleType(), True),
    StructField("abc", StringType(), True),
    StructField("abctype", StringType(), True),
    StructField("issueunit", StringType(), True),
    StructField("binnum", StringType(), True),
    StructField("lotnum", StringType(), True),
    StructField("changedate", TimestampType(), True),
    StructField("changeby", StringType(), True),
    StructField("invbalancesid", LongType(), True),
    StructField("orgid", StringType(), True),
])

# Labor (MXLABOR) - 20 fields
LABOR_SCHEMA = StructType([
    StructField("laborcode", StringType(), True),
    StructField("personid", StringType(), True),
    StructField("displayname", StringType(), True),
    StructField("labortype", StringType(), True),
    StructField("defaultcraft", StringType(), True),
    StructField("defaultshift", StringType(), True),
    StructField("defaultcrew", StringType(), True),
    StructField("defaultstoreroom", StringType(), True),
    StructField("defaultsite", StringType(), True),
    StructField("calnum", StringType(), True),
    StructField("orgid", StringType(), True),
    StructField("rate", DoubleType(), True),
    StructField("overtime", DoubleType(), True),
    StructField("contracttype", StringType(), True),
    StructField("status", StringType(), True),
    StructField("statusdate", TimestampType(), True),
    StructField("changedate", TimestampType(), True),
    StructField("changeby", StringType(), True),
    StructField("laborid", LongType(), True),
    StructField("allsite", BooleanType(), True),
])

# Work Order Tracking (MXWOTRACK) - 15 fields
WOTRACK_SCHEMA = StructType([
    StructField("wonum", StringType(), True),
    StructField("siteid", StringType(), True),
    StructField("orgid", StringType(), True),
    StructField("description", StringType(), True),
    StructField("status", StringType(), True),
    StructField("statusdate", TimestampType(), True),
    StructField("memo", StringType(), True),
    StructField("changeby", StringType(), True),
    StructField("changedate", TimestampType(), True),
    StructField("class", StringType(), True),
    StructField("longdescription", StringType(), True),
    StructField("wotrackid", LongType(), True),
    StructField("tracktype", StringType(), True),
    StructField("assetnum", StringType(), True),
    StructField("location", StringType(), True),
])

# Item Master (MXITEM) - 24 fields
ITEM_SCHEMA = StructType([
    StructField("itemnum", StringType(), True),
    StructField("description", StringType(), True),
    StructField("itemtype", StringType(), True),
    StructField("status", StringType(), True),
    StructField("statusdate", TimestampType(), True),
    StructField("itemsetid", StringType(), True),
    StructField("rotating", BooleanType(), True),
    StructField("lottype", StringType(), True),
    StructField("issueunit", StringType(), True),
    StructField("orderunit", StringType(), True),
    StructField("avgcost", DoubleType(), True),
    StructField("stdcost", DoubleType(), True),
    StructField("lastcost", DoubleType(), True),
    StructField("commodity", StringType(), True),
    StructField("commoditygroup", StringType(), True),
    StructField("category", StringType(), True),
    StructField("pluscisinhousecal", BooleanType(), True),
    StructField("pluscismobile", BooleanType(), True),
    StructField("itemid", LongType(), True),
    StructField("changedate", TimestampType(), True),
    StructField("changeby", StringType(), True),
    StructField("gldebitacct", StringType(), True),
    StructField("glcreditacct", StringType(), True),
    StructField("controlacc", StringType(), True),
])

# Purchase Requisition (MXPR) - 22 fields
PR_SCHEMA = StructType([
    StructField("prnum", StringType(), True),
    StructField("description", StringType(), True),
    StructField("status", StringType(), True),
    StructField("statusdate", TimestampType(), True),
    StructField("requestedby", StringType(), True),
    StructField("requesteddate", TimestampType(), True),
    StructField("requireddate", TimestampType(), True),
    StructField("siteid", StringType(), True),
    StructField("orgid", StringType(), True),
    StructField("storeloc", StringType(), True),
    StructField("priority", IntegerType(), True),
    StructField("totalcost", DoubleType(), True),
    StructField("pretaxtotal", DoubleType(), True),
    StructField("currencycode", StringType(), True),
    StructField("exchangerate", DoubleType(), True),
    StructField("supervisor", StringType(), True),
    StructField("changedate", TimestampType(), True),
    StructField("changeby", StringType(), True),
    StructField("prid", LongType(), True),
    StructField("lead", StringType(), True),
    StructField("financialperiod", StringType(), True),
    StructField("glaccount", StringType(), True),
])

# Mapping of object structure names to their schemas
PREDEFINED_SCHEMAS: Dict[str, StructType] = {
    "MXWODETAIL": WORKORDER_SCHEMA,
    "MXWO": WORKORDER_SCHEMA,  # Same schema as MXWODETAIL
    "MXASSET": ASSET_SCHEMA,
    "MXSR": SERVICE_REQUEST_SCHEMA,
    "MXPO": PURCHASE_ORDER_SCHEMA,
    "MXLOCATION": LOCATION_SCHEMA,
    "MXINVENTORY": INVENTORY_SCHEMA,
    "MXLABOR": LABOR_SCHEMA,
    "MXWOTRACK": WOTRACK_SCHEMA,
    "MXITEM": ITEM_SCHEMA,
    "MXPR": PR_SCHEMA,
}


def create_dynamic_schema(sample_record: Dict[str, Any]) -> StructType:
    """
    Create a PySpark schema dynamically from a sample Maximo record.
    
    Infers data types based on the values in the sample record:
    - Detects timestamps (ISO 8601 strings)
    - Detects integers and floats
    - Detects booleans (true/false, 1/0)
    - Defaults to StringType for everything else
    
    Args:
        sample_record: A dictionary representing one record from Maximo API
    
    Returns:
        StructType schema inferred from the sample record
    """
    fields = []
    
    for field_name, value in sample_record.items():
        # Infer type from value
        if value is None:
            # Default to string for null values
            field_type = StringType()
        elif isinstance(value, bool):
            field_type = BooleanType()
        elif isinstance(value, int):
            # Use LongType for large integers
            if value > 2147483647 or value < -2147483648:
                field_type = LongType()
            else:
                field_type = IntegerType()
        elif isinstance(value, float):
            field_type = DoubleType()
        elif isinstance(value, str):
            # Try to detect timestamps
            if _is_timestamp(value):
                field_type = TimestampType()
            # Try to detect numeric strings
            elif _is_numeric(value):
                if "." in value:
                    field_type = DoubleType()
                else:
                    field_type = IntegerType()
            # Try to detect boolean strings
            elif value.lower() in ("true", "false", "yes", "no", "y", "n"):
                field_type = BooleanType()
            else:
                field_type = StringType()
        else:
            field_type = StringType()
        
        fields.append(StructField(field_name, field_type, True))
    
    return StructType(fields)


def _is_timestamp(value: str) -> bool:
    """Check if a string looks like a timestamp."""
    if not value:
        return False
    
    # ISO 8601 format indicators
    if "T" in value and ("Z" in value or "+" in value or value.count(":") >= 2):
        return True
    
    # Date-only format (YYYY-MM-DD)
    if value.count("-") == 2 and len(value) >= 10:
        try:
            year, month, day = value[:10].split("-")
            return len(year) == 4 and len(month) <= 2 and len(day) <= 2
        except:
            pass
    
    return False


def _is_numeric(value: str) -> bool:
    """Check if a string represents a number."""
    try:
        float(value)
        return True
    except ValueError:
        return False

