
from pyspark import pipelines as dp
from pyspark.sql.functions import col

@dp.temporary_view
def fact_rides_source():

    return (
        spark.readStream.table("uber.silver.silver_obt")
        .select(
            "ride_id",
            "passenger_id",
            "driver_id",
            "vehicle_id",
            "payment_method_id",
            "pickup_city_id",
            "dropoff_city_id",
            "ride_status_id",
            "booking_timestamp",
            "pickup_timestamp",
            "dropoff_timestamp",
            "base_fare",
            "total_fare",
            "updated_at"
        )
    )

dp.create_streaming_table("fact_rides")

dp.create_auto_cdc_flow(
    target="fact_rides",
    source="fact_rides_source",
    keys=["ride_id"],
    sequence_by=col("updated_at"),
    stored_as_scd_type=1
)