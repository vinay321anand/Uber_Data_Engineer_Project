
CREATE OR REFRESH MATERIALIZED VIEW dim_payment
AS
SELECT
    payment_method_id,
    payment_method,
    is_card,
    requires_auth
FROM uber.bronze.map_payment_methods;