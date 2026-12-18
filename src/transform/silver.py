from common import config as cfg
from pyspark import pipelines as dp
from pyspark.sql.functions import col, lpad, split, when, year
from pyspark.sql.types import StringType, TimestampType, DoubleType, IntegerType


fema_catalog = spark.conf.get("fema.catalog_name")

FAIL_RULES = {
    "valid_claim_id":"claim_id IS NOT NULL",
    "valid_date_of_loss":"date_of_loss IS NOT NULL AND to_date(date_of_loss) <= current_date()",
}

MONITOR_RULES = {
    # Data Range Validation
    "water_depth_non_negative":"water_depth IS NULL OR water_depth >= 0",
    "latitude_in_range":"latitude IS NULL OR latitude BETWEEN -90 AND 90",
    "longitude_in_range":"longitude IS NULL OR longitude BETWEEN -180 AND 180",

    # Financial Data - NULL Checks
    "building_property_value_not_null":"building_property_value IS NOT NULL",
    "total_building_insurance_coverage_not_null":"total_building_insurance_coverage IS NOT NULL",
    "building_damage_amount_not_null":"building_damage_amount IS NOT NULL",
    "building_replacement_cost_not_null":"building_replacement_cost IS NOT NULL",
    "net_building_payment_amount_not_null":"net_building_payment_amount IS NOT NULL",
    "total_contents_insurance_coverage_not_null":"total_contents_insurance_coverage IS NOT NULL",
    "contents_damage_amount_not_null":"contents_damage_amount IS NOT NULL",
    "net_contents_payment_amount_not_null":"net_contents_payment_amount IS NOT NULL",

    # Financial Data - Negative Value Checks
    "building_property_value_non_negative":
        "building_property_value IS NULL OR building_property_value >= 0",

    "total_building_insurance_coverage_non_negative":
        "total_building_insurance_coverage IS NULL OR total_building_insurance_coverage >= 0",

    "building_damage_amount_non_negative":
        "building_damage_amount IS NULL OR building_damage_amount >= 0",

    "building_replacement_cost_non_negative":
        "building_replacement_cost IS NULL OR building_replacement_cost >= 0",

    "net_building_payment_amount_non_negative":
        "net_building_payment_amount IS NULL OR net_building_payment_amount >= 0",

    "total_contents_insurance_coverage_non_negative":
        "total_contents_insurance_coverage IS NULL OR total_contents_insurance_coverage >= 0",

    "contents_damage_amount_non_negative":
        "contents_damage_amount IS NULL OR contents_damage_amount >= 0",

    "net_contents_payment_amount_non_negative":
        "net_contents_payment_amount IS NULL OR net_contents_payment_amount >= 0"
}


@dp.materialized_view(
    name=f"{fema_catalog}.{cfg.SILVER_TABLE}",
)
@dp.expect_all_or_fail(FAIL_RULES)
@dp.expect_all(MONITOR_RULES)
def silver_cleaned_claims():

    raw_df = spark.read.table(f"{fema_catalog}.{cfg.BRONZE_TABLE}")
    
    cleaned_df = (
        raw_df
        .filter(col("__END_AT").isNull())
        .select(
            col("id").cast(StringType()).alias("claim_id"),
            col("floodEvent").cast(StringType()).alias("flood_event"),               
            col("dateOfLoss").cast(TimestampType()).alias("date_of_loss"),
            col("originalConstructionDate").cast(TimestampType()).alias("original_construction_date"),               
            col("state").cast(StringType()).alias("state"),
            lpad(split(col("reportedZipCode").cast(StringType()), r"[\.\-]")[0], 5, "0").alias("reported_zip_code"), 
            col("latitude").cast(DoubleType()).alias("latitude"),
            col("longitude").cast(DoubleType()).alias("longitude"),
            col("ratedFloodZone").cast(StringType()).alias("rated_flood_zone"),               
            col("occupancyType").cast(DoubleType()).cast(IntegerType()).alias("occupancy_type"),
            col("primaryResidenceIndicator").cast(DoubleType()).cast(IntegerType()).alias("primary_residence_indicator"),
            col("elevationDifference").cast(DoubleType()).alias("elevation_difference"),
            col("waterDepth").cast(DoubleType()).alias("water_depth"),
            col("buildingPropertyValue").cast(DoubleType()).alias("building_property_value"),
            col("totalBuildingInsuranceCoverage").cast(DoubleType()).alias("total_building_insurance_coverage"),
            col("buildingDamageAmount").cast(DoubleType()).alias("building_damage_amount"),
            col("buildingReplacementCost").cast(DoubleType()).alias("building_replacement_cost"),
            col("netBuildingPaymentAmount").cast(DoubleType()).alias("net_building_payment_amount"),
            col("totalContentsInsuranceCoverage").cast(DoubleType()).alias("total_contents_insurance_coverage"),
            col("contentsDamageAmount").cast(DoubleType()).alias("contents_damage_amount"),
            col("netContentsPaymentAmount").cast(DoubleType()).alias("net_contents_payment_amount"),               
            col("buildingDeductibleCode").cast(StringType()).alias("building_deductible_code"),
            col("causeOfDamage").cast(StringType()).alias("cause_of_damage"),
            when(col("nonPaymentReasonBuilding").cast(StringType()).rlike(r"^\d+(\.0)?$"), 
                lpad(split(col("nonPaymentReasonBuilding").cast(StringType()), r"\.")[0], 2, "0")
            )
            .otherwise(col("nonPaymentReasonBuilding").cast(StringType()))
            .alias("non_payment_reason_building"),
            col("source_updated_at").cast(TimestampType()).alias("source_updated_at")
        )
        .withColumn("year_of_loss", year(col("date_of_loss")))
        .fillna("Unknown", subset=[
            "flood_event", 
            "state", 
            "reported_zip_code",
            "rated_flood_zone", 
            "building_deductible_code", 
            "cause_of_damage"
        ])
        .fillna("Not Applicable", subset=["non_payment_reason_building"])
    )

    return cleaned_df