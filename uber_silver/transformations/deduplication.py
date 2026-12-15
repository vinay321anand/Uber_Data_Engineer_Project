
from pyspark import pipelines as dp

@dp.table(
    name="rides_clean",
    comment="Ride events after event-level deduplication"
)
def rides_clean():

    df = spark.readStream.table(
        "uber.silver.rides_validated"
    )

    return df.dropDuplicates(["event_id"])