-- Une ligne par session : durée, profondeur et conversion.
CREATE OR REPLACE TABLE analytics.session_metrics AS
SELECT
    session_id,
    user_id,
    MIN(event_timestamp)                                          AS session_start,
    MAX(event_timestamp)                                          AS session_end,
    DATEDIFF('second', MIN(event_timestamp), MAX(event_timestamp)) AS duration_seconds,
    COUNT_IF(event_type = 'page_view')                            AS page_views,
    COUNT_IF(event_type = 'add_to_cart')                          AS add_to_carts,
    COUNT_IF(event_type = 'purchase')                             AS purchases,
    COALESCE(SUM(order_amount), 0)                                AS revenue,
    COUNT_IF(event_type = 'purchase') > 0                         AS is_converted
FROM staging.events
GROUP BY session_id, user_id;
