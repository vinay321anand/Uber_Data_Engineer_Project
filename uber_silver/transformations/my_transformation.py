from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

bulk_schema = spark.table(
    "uber.bronze.bulk_rides"
).schema

rides_schema = StructType([
    StructField(
        field.name,
        TimestampType() if field.name in [
            "booking_timestamp",
            "pickup_timestamp",
            "dropoff_timestamp"
        ] else field.dataType,
        True
    )
    for field in bulk_schema.fields
])

rides_schema.add("event_id", StringType(), True)
rides_schema.add("updated_at", TimestampType(), True)

dp.create_streaming_table(
    name="stg_rides",
    schema=rides_schema
)

@dp.append_flow(
    target="stg_rides",
    once=True
)
def rides_bulk():

    df = spark.read.table("uber.bronze.bulk_rides")

    df = (
        df.withColumn(
            "booking_timestamp",
            col("booking_timestamp").cast("timestamp")
        )
        .withColumn(
            "pickup_timestamp",
            col("pickup_timestamp").cast("timestamp")
        )
        .withColumn(
            "dropoff_timestamp",
            col("dropoff_timestamp").cast("timestamp")
        )
        .withColumn(
            "event_id",
            concat(lit("historical-"), col("ride_id"))
        )
        .withColumn(
            "updated_at",
            col("dropoff_timestamp")
        )
    )

    return df

@dp.append_flow(target="stg_rides")
def rides_stream():

    df = spark.readStream.table(
        "uber.bronze.rides_raw"
    )

    df = df.withColumn(
        "parsed_rides",
        from_json(col("rides"), rides_schema)
    ).select("parsed_rides.*")

    return df