-- Vue BI : segment de fidélité et statut d'activité de chaque client.
CREATE OR REPLACE VIEW analytics.customer_behavior_report AS
SELECT
    customer_id,
    session_count,
    total_orders,
    total_revenue,
    average_order_value,
    session_conversion_rate,
    first_purchase_at,
    last_purchase_at,
    days_since_last_purchase,
    CASE
        WHEN total_orders >= 5 THEN 'VIP'
        WHEN total_orders >= 2 THEN 'Returning'
        WHEN total_orders = 1  THEN 'New'
        ELSE 'Prospect'
    END AS customer_segment,
    CASE
        WHEN total_orders = 0                  THEN 'never_purchased'
        WHEN days_since_last_purchase <= 90    THEN 'active'
        WHEN days_since_last_purchase <= 180   THEN 'at_risk'
        ELSE 'churned'
    END AS activity_status
FROM analytics.customer_metrics;
