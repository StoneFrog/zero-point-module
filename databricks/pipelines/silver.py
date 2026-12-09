"""Triggered Lakeflow pipeline for current ENTSO-E day-ahead prices."""

import sys
from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from src.energy_pipeline.entsoe import response

CATALOG = spark.conf.get("energy.catalog", "energy")
BRONZE_TABLE = f"`{CATALOG}`.`bronze`.`entsoe_day_ahead`"
QUALITY_TABLE = f"`{CATALOG}`.`operations`.`quality_log`"
REPOSITORY_ROOT = str(Path(response.__file__).parents[3])
RESPONSE_SCHEMA = f"""
    validation_error STRING,
    intervals ARRAY<STRUCT<interval_start_utc: TIMESTAMP, interval_end_utc: TIMESTAMP,
        resolution_minutes: INT, price: DECIMAL({response.PRICE_PRECISION}, {response.PRICE_SCALE}),
        currency: STRING, measure_unit: STRING>>
"""


@F.udf(returnType=RESPONSE_SCHEMA, useArrow=False)
def validate_response(payload, zone_eic, window_start, window_end):
    # Lakeflow adds the pipeline root to the driver path. Workers import it here.
    if REPOSITORY_ROOT not in sys.path:
        sys.path.insert(0, REPOSITORY_ROOT)
    from src.energy_pipeline.entsoe.response import validate_day_ahead_response

    return validate_day_ahead_response(payload, zone_eic, window_start, window_end)


@dp.table(private=True)
def validated_responses():
    bronze = spark.readStream.table(BRONZE_TABLE).where(
        (F.col("document_type") == "A44")
        & (F.col("market_agreement_type") == "A01")
        & (F.col("request_timezone") == "Europe/Brussels")
    )
    return bronze.select(
        "response_id",
        "batch_id",
        "zone_code",
        "zone_eic",
        "delivery_date",
        F.col("ingested_at").alias("source_ingested_at"),
        F.current_timestamp().alias("validated_at"),
        validate_response(
            "payload",
            "zone_eic",
            F.unix_micros("requested_period_start_utc"),
            F.unix_micros("requested_period_end_utc"),
        ).alias("validation"),
    ).select("*", "validation.*").drop("validation")


@dp.table(name=QUALITY_TABLE)
def quality_log():
    return spark.readStream.table("validated_responses").select(
        "response_id",
        "batch_id",
        "zone_code",
        "zone_eic",
        "delivery_date",
        "source_ingested_at",
        "validated_at",
        F.when(F.col("validation_error").isNull(), "valid").otherwise("invalid").alias("outcome"),
        "validation_error",
    )


@dp.table(
    replace_using=["zone_eic", "delivery_date"],
    sequence_by=F.struct("source_ingested_at", "response_id"),
)
def day_ahead_prices():
    # Exploding after validation keeps every interval of a response in one update.
    return (
        spark.readStream.table("validated_responses")
        .where(F.col("validation_error").isNull())
        .select(
            "zone_code",
            "zone_eic",
            "delivery_date",
            "response_id",
            "source_ingested_at",
            F.explode("intervals").alias("interval"),
        )
        .select("*", "interval.*")
        .drop("interval")
    )
