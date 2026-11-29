"""PySpark transformations for one month of NYC yellow-taxi trips.

Each step is a small function from DataFrame to DataFrame so it can be unit-tested
on a handful of rows (see tests/test_transforms.py).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from taxi_pipeline.config import YearMonth

# canonical name -> (TLC source column, Spark type). Source names are matched
# case-insensitively because TLC has changed them over the years (Airport_fee vs airport_fee).
SCHEMA: dict[str, tuple[str, T.DataType]] = {
    "vendor_id": ("VendorID", T.IntegerType()),
    "pickup_ts": ("tpep_pickup_datetime", T.TimestampType()),
    "dropoff_ts": ("tpep_dropoff_datetime", T.TimestampType()),
    "passenger_count": ("passenger_count", T.IntegerType()),
    "trip_distance": ("trip_distance", T.DoubleType()),
    "rate_code_id": ("RatecodeID", T.IntegerType()),
    "store_and_fwd_flag": ("store_and_fwd_flag", T.StringType()),
    "pickup_zone_id": ("PULocationID", T.IntegerType()),
    "dropoff_zone_id": ("DOLocationID", T.IntegerType()),
    "payment_type": ("payment_type", T.IntegerType()),
    "fare_amount": ("fare_amount", T.DoubleType()),
    "extra": ("extra", T.DoubleType()),
    "mta_tax": ("mta_tax", T.DoubleType()),
    "tip_amount": ("tip_amount", T.DoubleType()),
    "tolls_amount": ("tolls_amount", T.DoubleType()),
    "improvement_surcharge": ("improvement_surcharge", T.DoubleType()),
    "total_amount": ("total_amount", T.DoubleType()),
    "congestion_surcharge": ("congestion_surcharge", T.DoubleType()),
    "airport_fee": ("Airport_fee", T.DoubleType()),
}

# Without these the row cannot be used at all, so a file missing them fails fast.
REQUIRED = {
    "pickup_ts",
    "dropoff_ts",
    "trip_distance",
    "pickup_zone_id",
    "dropoff_zone_id",
    "fare_amount",
    "total_amount",
}

# Two rows that agree on all of these are the same trip recorded twice.
DEDUP_KEYS = [
    "vendor_id",
    "pickup_ts",
    "dropoff_ts",
    "pickup_zone_id",
    "dropoff_zone_id",
    "trip_distance",
    "fare_amount",
    "total_amount",
]

OUTPUT_COLUMNS = [
    "trip_id",
    "year_month",
    "vendor_id",
    "pickup_ts",
    "dropoff_ts",
    "pickup_date",
    "pickup_hour",
    "pickup_day_of_week",
    "is_weekend",
    "pickup_zone_id",
    "dropoff_zone_id",
    "pickup_borough",
    "dropoff_borough",
    "passenger_count",
    "trip_distance",
    "trip_duration_min",
    "avg_speed_mph",
    "rate_code_id",
    "store_and_fwd_flag",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "congestion_surcharge",
    "airport_fee",
    "total_amount",
    "tip_pct",
]

MAX_DURATION_MIN = 6 * 60
MAX_DISTANCE_MI = 200
MAX_TOTAL_USD = 1000


def normalize_schema(df: DataFrame) -> DataFrame:
    """Rename TLC columns to snake_case and cast them to stable types."""
    by_lower = {name.lower(): name for name in df.columns}
    missing = sorted(c for c in REQUIRED if SCHEMA[c][0].lower() not in by_lower)
    if missing:
        raise ValueError(f"source file is missing required columns: {missing}")

    columns = []
    for canonical, (source, dtype) in SCHEMA.items():
        actual = by_lower.get(source.lower())
        column = F.col(f"`{actual}`").cast(dtype) if actual else F.lit(None).cast(dtype)
        columns.append(column.alias(canonical))
    return df.select(*columns)


def read_zones(df: DataFrame) -> DataFrame:
    """``taxi_zone_lookup.csv`` -> (zone_id, borough)."""
    return df.select(
        F.col("LocationID").cast(T.IntegerType()).alias("zone_id"),
        F.col("Borough").alias("borough"),
    )


def join_zones(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Add pickup and dropoff borough. The lookup has 265 rows, so it is broadcast."""
    pickup = F.broadcast(
        zones.select(F.col("zone_id").alias("pickup_zone_id"), F.col("borough").alias("pickup_borough"))
    )
    dropoff = F.broadcast(
        zones.select(F.col("zone_id").alias("dropoff_zone_id"), F.col("borough").alias("dropoff_borough"))
    )
    return trips.join(pickup, "pickup_zone_id", "left").join(dropoff, "dropoff_zone_id", "left")


def _duration_min() -> Column:
    return (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0


def add_reject_reason(df: DataFrame, ym: YearMonth) -> DataFrame:
    """Tag each row with the first quality rule it breaks (null = row is clean).

    The order here must match ``quality.REJECT_REASONS``.
    """
    # Parse month bounds as strings so they use the Spark session time zone (UTC), exactly
    # like the trip timestamps. A Python datetime literal would use the laptop's time zone.
    nxt = ym.next()
    start = F.to_timestamp(F.lit(f"{ym.label}-01 00:00:00"))
    end = F.to_timestamp(F.lit(f"{nxt.label}-01 00:00:00"))
    duration = _duration_min()

    reason = (
        F.when(F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull(), "missing_timestamp")
        .when((F.col("pickup_ts") < start) | (F.col("pickup_ts") >= end), "pickup_outside_month")
        .when(duration <= 0, "non_positive_duration")
        .when(duration > MAX_DURATION_MIN, "duration_over_6h")
        .when(F.col("trip_distance").isNull() | (F.col("trip_distance") <= 0), "non_positive_distance")
        .when(F.col("trip_distance") > MAX_DISTANCE_MI, "distance_over_200mi")
        .when(
            F.col("fare_amount").isNull()
            | F.col("total_amount").isNull()
            | (F.col("fare_amount") < 0)
            | (F.col("total_amount") < 0),
            "negative_amount",
        )
        .when(F.col("total_amount") > MAX_TOTAL_USD, "total_over_1000")
        .when(
            F.col("pickup_borough").isNull() | F.col("dropoff_borough").isNull(),
            "unknown_zone_id",
        )
    )
    return df.withColumn("reject_reason", reason)


def add_derived_columns(df: DataFrame, ym: YearMonth) -> DataFrame:
    """Columns that make the warehouse simpler and portable across SQL dialects."""
    duration = _duration_min()
    key_parts = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in DEDUP_KEYS]
    tip_pct = F.when(
        (F.col("payment_type") == 1) & (F.col("fare_amount") > 0),  # tips are only recorded for cards
        F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2),
    )
    return (
        df.withColumn("trip_id", F.sha2(F.concat_ws("|", *key_parts), 256))
        .withColumn("year_month", F.lit(ym.as_int))
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        .withColumn("pickup_day_of_week", F.dayofweek("pickup_ts"))  # 1 = Sunday ... 7 = Saturday
        .withColumn("is_weekend", F.dayofweek("pickup_ts").isin(1, 7))
        .withColumn("trip_duration_min", F.round(duration, 2))
        .withColumn("avg_speed_mph", F.round(F.col("trip_distance") / (duration / 60.0), 2))
        .withColumn("tip_pct", tip_pct)
    )


def deduplicate(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(DEDUP_KEYS)


def split_clean_and_rejected(flagged: DataFrame, ym: YearMonth) -> tuple[DataFrame, DataFrame]:
    clean = add_derived_columns(flagged.filter(F.col("reject_reason").isNull()), ym)
    rejected = flagged.filter(F.col("reject_reason").isNotNull())
    return clean.select(*OUTPUT_COLUMNS), rejected
