from pyspark import pipelines as dp
from pyspark.sql.functions import *

rules = {
    "valid_ride_id": "ride_id IS NOT NULL",
    "valid_event_id": "event_id IS NOT NULL",
    "valid_sequence": "updated_at IS NOT NULL",
    "valid_passenger": "passenger_id IS NOT NULL",
    "valid_fare": "total_fare IS NOT NULL AND total_fare >= 0"
}

@dp.table(name="rides_validated")
@dp.expect_all_or_drop(rules)
def rides_validated():

    return spark.readStream.table(
        "uber.silver.stg_rides"
    )

valid_condition = " AND ".join(
    f"({rule})" for rule in rules.values()
)

@dp.table(name="rides_quarantine")
def rides_quarantine():

    return (
        spark.readStream.table("uber.silver.stg_rides")
        .filter(f"NOT ({valid_condition})")
    )   
















