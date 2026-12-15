
CREATE OR REFRESH STREAMING TABLE silver_obt
AS
SELECT
    r.*,
    vm.vehicle_make,
    vt.vehicle_type,
    vt.description AS vehicle_description,
    vt.base_rate,
    vt.per_mile,
    vt.per_minute,
    rs.ride_status,
    rs.is_completed,
    pm.payment_method,
    pm.is_card,
    pm.requires_auth,
    c.city AS pickup_city,
    c.state,
    c.region,
    cr.cancellation_reason

FROM STREAM(uber.silver.rides_clean) r

LEFT JOIN uber.bronze.map_vehicle_makes vm
    ON r.vehicle_make_id = vm.vehicle_make_id

LEFT JOIN uber.bronze.map_vehicle_types vt
    ON r.vehicle_type_id = vt.vehicle_type_id

LEFT JOIN uber.bronze.map_ride_statuses rs
    ON r.ride_status_id = rs.ride_status_id

LEFT JOIN uber.bronze.map_payment_methods pm
    ON r.payment_method_id = pm.payment_method_id

LEFT JOIN uber.bronze.map_cities c
    ON r.pickup_city_id = c.city_id

LEFT JOIN uber.bronze.map_cancellation_reasons cr
    ON r.cancellation_reason_id = cr.cancellation_reason_id;





