from common import config as cfg
from pyspark import pipelines as dp
from pyspark.sql.functions import col, when, year, lit
from pyspark.sql.types import DoubleType, IntegerType


fema_catalog = spark.conf.get("fema.catalog_name")

FACT_DQ_RULES = {

    # Building Age
    "valid_building_age":
        """
        building_age_at_loss <=>
        CASE
            WHEN year(original_construction_date) <= year_of_loss
            THEN year_of_loss - year(original_construction_date)
            ELSE CAST(NULL AS INT)
        END
        """,

    # Total Damage Amount
    "valid_total_damage":
        """
        total_damage_amount <=>
        ROUND(building_damage_amount + contents_damage_amount, 2)
        """,

    # Total Net Payment
    "valid_total_net_payment":
        """
        total_net_payment <=>
        ROUND(net_building_payment_amount + net_contents_payment_amount, 2)
        """,

    # Coverage Percentage
    "valid_coverage_percentage":
        """
        coverage_percentage <=>
        CASE
            WHEN total_damage_amount IS NULL
                THEN CAST(NULL AS DOUBLE)
            WHEN total_damage_amount <= 0
                THEN 0.0
            WHEN total_net_payment IS NULL
                THEN CAST(NULL AS DOUBLE)
            ELSE ROUND(
                (total_net_payment / total_damage_amount) * 100,
                2
            )
        END
        """,

    # Underinsured Flag
    "valid_underinsured_flag":
        """
        is_underinsured <=>
        CASE
            WHEN total_building_insurance_coverage IS NULL
                OR building_replacement_cost IS NULL
                THEN CAST(NULL AS INT)
            WHEN total_building_insurance_coverage < building_replacement_cost
                THEN 1
            ELSE 0
        END
        """
}

FACT_COLUMNS = [
    "claim_id",
    "flood_event",
    "date_of_loss",
    "year_of_loss",
    "building_age_at_loss",
    "state",
    "reported_zip_code",
    "latitude",
    "longitude",
    "rated_flood_zone",
    "occupancy_type",
    "primary_residence_indicator",
    "elevation_difference",
    "water_depth",
    "building_property_value",
    "total_building_insurance_coverage",
    "building_damage_amount",
    "building_replacement_cost",
    "net_building_payment_amount",
    "total_contents_insurance_coverage",
    "contents_damage_amount",
    "net_contents_payment_amount",
    "building_deductible_code",
    "cause_of_damage",
    "non_payment_reason_building",
    "total_damage_amount",
    "total_net_payment",
    "coverage_percentage",
    "is_underinsured",
]


@dp.materialized_view(
    name=f"{fema_catalog}.{cfg.GOLD_FACT_TABLE}",
)
@dp.expect_all_or_fail(FACT_DQ_RULES)
def gold_fact_claims():

    cleaned_df = spark.read.table(f"{fema_catalog}.{cfg.SILVER_TABLE}")

    derived_df = (
        cleaned_df

        .withColumn("building_age_at_loss",
            when(
                year(col("original_construction_date")) <= col("year_of_loss"),
                col("year_of_loss") - year(col("original_construction_date"))
            )
            .otherwise(lit(None).cast(IntegerType()))
        )

        .withColumn( "total_damage_amount",
            round( col("building_damage_amount") + col("contents_damage_amount"), 2)
        )

        .withColumn( "total_net_payment",
            round(col("net_building_payment_amount") + col("net_contents_payment_amount"), 2)
        )

        .withColumn( "coverage_percentage",
            when(col("total_damage_amount").isNull(), lit(None).cast(DoubleType()))
            .when(col("total_damage_amount") <= 0, lit(0.0))
            .when(col("total_net_payment").isNull(),lit(None).cast(DoubleType()))
            .otherwise(round((col("total_net_payment") / col("total_damage_amount")) * 100, 2))
        )

        .withColumn("is_underinsured",
            when( col("total_building_insurance_coverage").isNull() | col("building_replacement_cost").isNull(),
                lit(None).cast(IntegerType())
            )
            .when(col("total_building_insurance_coverage") < col("building_replacement_cost"), 1)
            .otherwise(0)
        )
    )

    fact_df = (
        derived_df
        .select(*FACT_COLUMNS)
    )

    return fact_df