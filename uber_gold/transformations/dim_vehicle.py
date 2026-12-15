
from pyspark import pipelines as dp
from pyspark.sql.functions import col

@dp.temporary_view
def vehicle_source():

    return (
        spark.readStream.table("uber.silver.silver_obt")
        .select(
            "vehicle_id",
            "vehicle_make_id",
            "vehicle_make",
            "vehicle_type_id",
            "vehicle_type",
            "updated_at"
        )
        .filter(col("vehicle_id").isNotNull())
    )

dp.create_streaming_table("dim_vehicle")

dp.create_auto_cdc_flow(
    target="dim_vehicle",
    source="vehicle_source",
    keys=["vehicle_id"],
    sequence_by=col("updated_at"),
    except_column_list=["updated_at"],
    stored_as_scd_type=1
)