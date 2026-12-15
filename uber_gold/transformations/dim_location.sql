
CREATE OR REFRESH MATERIALIZED VIEW dim_location
AS
SELECT
    city_id,
    city,
    state,
    region
FROM uber.bronze.map_cities;