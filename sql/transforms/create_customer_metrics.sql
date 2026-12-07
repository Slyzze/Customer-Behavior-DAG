-- Une ligne par client : engagement, fréquence, valeur et récence (RFM).
CREATE OR REPLACE TABLE analytics.customer_metrics AS
SELECT
    user_id                                                        AS customer_id,
    COUNT(*)                                                       AS session_count,
    SUM(purchases)                                                 AS total_orders,
    SUM(revenue)                                                   AS total_revenue,
    SUM(revenue) / NULLIF(SUM(purchases), 0)                       AS average_order_value,
    AVG(IFF(is_converted, 1, 0))                                   AS session_conversion_rate,
    MIN(session_start)                                             AS first_seen,
    MIN(IFF(is_converted, session_start, NULL))                    AS first_purchase_at,
    MAX(IFF(is_converted, session_start, NULL))                    AS last_purchase_at,
    DATEDIFF('day', MAX(IFF(is_converted, session_start, NULL)), '{{ ds }}'::DATE)
                                                                   AS days_since_last_purchase,
    DATEDIFF('day', MIN(IFF(is_converted, session_start, NULL)),
                    MAX(IFF(is_converted, session_start, NULL)))
        / NULLIF(SUM(purchases) - 1, 0)                            AS avg_days_between_orders
FROM analytics.session_metrics
GROUP BY user_id;
