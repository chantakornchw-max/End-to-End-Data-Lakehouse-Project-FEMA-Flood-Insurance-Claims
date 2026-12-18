from pyspark import pipelines as dp
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)


catalog = spark.conf.get("fema.catalog_name")

# --------------------------------------------------
# Dimension 1: dim_occupancy_type
# --------------------------------------------------
OCCUPANCY_DATA = [
    (1, "Single Family Residence"),
    (2, "2 to 4 Unit Residential Building"),
    (3, "Residential Building with > 4 Units"),
    (4, "Non-Residential Building"),
    (6, "Non-Residential - Business"),
    (11, "Single Family Residential (Excl. Mobile Home)"),
    (12, "Residential Non-Condo (2-4 Units)"),
    (13, "Residential Non-Condo (5+ Units)"),
    (14, "Residential Mobile/Manufactured Home"),
    (15, "Residential Condo Association"),
    (16, "Single Residential Unit within Multi-Unit Building"),
    (17, "Non-Residential Mobile/Manufactured Home"),
    (18, "Non-Residential Building (General)"),
    (19, "Non-Residential Unit within Multi-Unit Building")
]

OCCUPANCY_SCHEMA = StructType([
    StructField("occupancy_type", IntegerType(), False),
    StructField("occupancy_type_description", StringType(), False)
])


@dp.materialized_view(
    name=f"{catalog}.gold.dim_occupancy_type",
    comment="Reference mapping for FEMA occupancy type codes."
)
def dim_occupancy_type():
    return spark.createDataFrame(
        OCCUPANCY_DATA,
        schema=OCCUPANCY_SCHEMA
    )


# --------------------------------------------------
# Dimension 2: dim_primary_residence
# --------------------------------------------------
PRIMARY_RESIDENCE_DATA = [
    (1, "Yes (Primary Residence)"),
    (0, "No (Not a Primary Residence)")
]

PRIMARY_RESIDENCE_SCHEMA = StructType([
    StructField("primary_residence_indicator", IntegerType(), False),
    StructField("primary_residence_description", StringType(), False)
])


@dp.materialized_view(
    name=f"{catalog}.gold.dim_primary_residence",
    comment="Reference mapping for primary residence indicators."
)
def dim_primary_residence():
    return spark.createDataFrame(
        PRIMARY_RESIDENCE_DATA,
        schema=PRIMARY_RESIDENCE_SCHEMA
    )


# --------------------------------------------------
# Dimension 3: dim_building_deductible
# --------------------------------------------------
BUILDING_DEDUCTIBLE_DATA = [
    ("0", "$500"),
    ("1", "$1,000"),
    ("2", "$2,000"),
    ("3", "$3,000"),
    ("4", "$4,000"),
    ("5", "$5,000"),
    ("9", "$750"),
    ("A", "$10,000"),
    ("B", "$15,000"),
    ("C", "$20,000"),
    ("D", "$25,000"),
    ("E", "$50,000"),
    ("F", "$1,250"),
    ("G", "$1,500"),
    ("H", "$200 (Group Policies Only)"),
    ("Unknown", "Unknown / Missing in Source")
]

BUILDING_DEDUCTIBLE_SCHEMA = StructType([
    StructField("building_deductible_code", StringType(), False),
    StructField("building_deductible_description", StringType(), False)
])


@dp.materialized_view(
    name=f"{catalog}.gold.dim_building_deductible",
    comment="Reference mapping for building deductible codes."
)
def dim_building_deductible():
    return spark.createDataFrame(
        BUILDING_DEDUCTIBLE_DATA,
        schema=BUILDING_DEDUCTIBLE_SCHEMA
    )


# --------------------------------------------------
# Dimension 4: dim_cause_of_damage
# --------------------------------------------------
CAUSE_OF_DAMAGE_DATA = [
    ("0", "Other causes"),
    ("1", "Tidal water overflow"),
    ("2", "Stream, river, or lake overflow"),
    ("3", "Alluvial fan overflow"),
    ("4", "Accumulation of rainfall or snowmelt"),
    ("7", "Erosion-demolition"),
    ("8", "Erosion-removal"),
    ("9", "Earth movement, landslide, subsidence"),
    ("A", "Closed basin lake"),
    ("B", "Expedited (No site inspection)"),
    ("C", "Expedited (Follow-up site inspection)"),
    ("D", "Expedited (Remote Adjustment)"),
    ("Unknown", "Unknown / Missing in Source")
]

CAUSE_OF_DAMAGE_SCHEMA = StructType([
    StructField("cause_of_damage", StringType(), False),
    StructField("cause_of_damage_description", StringType(), False)
])


@dp.materialized_view(
    name=f"{catalog}.gold.dim_cause_of_damage",
    comment="Reference mapping for causes of flood damage."
)
def dim_cause_of_damage():
    return spark.createDataFrame(
        CAUSE_OF_DAMAGE_DATA,
        schema=CAUSE_OF_DAMAGE_SCHEMA
    )


# --------------------------------------------------
# Dimension 5: dim_non_payment_reason
# --------------------------------------------------
NON_PAYMENT_REASON_DATA = [
    ("01", "Claim denied (less than deductible)"),
    ("02", "Seepage"),
    ("03", "Backup drains"),
    ("04", "Shrubs not covered"),
    ("05", "Sea wall"),
    ("06", "Not actual flood"),
    ("07", "Loss in progress"),
    ("08", "Failure to pursue claim"),
    ("09", "Debris removal only"),
    ("10", "Fire"),
    ("11", "Fence damage"),
    ("12", "Hydrostatic pressure"),
    ("13", "Drainage clogged"),
    ("14", "Boat piers"),
    ("15", "Not insured (damage before policy)"),
    ("16", "Not insured (wind damage)"),
    ("17", "Erosion type not in flood definition"),
    ("18", "Landslide"),
    ("19", "Mudflow type not in flood definition"),
    ("20", "No demonstrable damage"),
    ("97", "Other"),
    ("98", "Error-delete claim"),
    ("99", "Erroneous assignment"),
    ("Not Applicable", "Paid or N/A")
]

NON_PAYMENT_REASON_SCHEMA = StructType([
    StructField("non_payment_reason_building", StringType(), False),
    StructField("non_payment_reason_description", StringType(), False)
])


@dp.materialized_view(
    name=f"{catalog}.gold.dim_non_payment_reason",
    comment="Reference mapping for building non-payment reasons."
)
def dim_non_payment_reason():
    return spark.createDataFrame(
        NON_PAYMENT_REASON_DATA,
        schema=NON_PAYMENT_REASON_SCHEMA
    )


# --------------------------------------------------
# Dimension 6: dim_is_underinsured
# --------------------------------------------------
UNDERINSURED_DATA = [
    (0, "Adequately Insured"),
    (1, "Underinsured")
]

UNDERINSURED_SCHEMA = StructType([
    StructField("is_underinsured", IntegerType(), False),
    StructField("insurance_coverage_status", StringType(), False)
])


@dp.materialized_view(
    name=f"{catalog}.gold.dim_is_underinsured",
    comment="Reference mapping for insurance coverage status."
)
def dim_is_underinsured():
    return spark.createDataFrame(
        UNDERINSURED_DATA,
        schema=UNDERINSURED_SCHEMA
    )