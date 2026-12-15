
from pyspark import pipelines as dp
from pyspark.sql.functions import col

@dp.temporary_view
def passenger_source():

    return (
        spark.readStream.table("uber.silver.silver_obt")
        .select(
            "passenger_id",
            "passenger_name",
            "passenger_email",
            "passenger_phone",
            "updated_at"
        )
    )

dp.create_streaming_table("dim_passenger")

dp.create_auto_cdc_flow(
    target="dim_passenger",
    source="passenger_source",
    keys=["passenger_id"],
    sequence_by=col("updated_at"),
    except_column_list=["updated_at"],
    stored_as_scd_type=1
)






