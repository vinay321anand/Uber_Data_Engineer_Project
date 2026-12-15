

from pyspark import pipelines as dp
from pyspark.sql.functions import col

@dp.temporary_view
def driver_source():

    return (
        spark.readStream.table("uber.silver.silver_obt")
        .select(
            "driver_id",
            "driver_name",
            "driver_rating",
            "updated_at"
        )
        .filter(col("driver_id").isNotNull())
    )

dp.create_streaming_table("dim_driver")

dp.create_auto_cdc_flow(
    target="dim_driver",
    source="driver_source",
    keys=["driver_id"],
    sequence_by=col("updated_at"),
    except_column_list=["updated_at"],
    stored_as_scd_type=2,
    track_history_column_list=["driver_rating"]
)
