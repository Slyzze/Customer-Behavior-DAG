-- Rétention par cohorte : part des clients d'une cohorte (mois du 1er achat)
-- qui rachètent N mois plus tard. Alimente une heatmap cohorte × mois.
CREATE OR REPLACE VIEW analytics.cohort_retention AS
WITH purchases AS (
    SELECT DISTINCT user_id, DATE_TRUNC('month', event_timestamp) AS purchase_month
    FROM staging.events
    WHERE event_type = 'purchase'
),
cohorts AS (
    SELECT user_id, MIN(purchase_month) AS cohort_month
    FROM purchases
    GROUP BY user_id
),
cohort_size AS (
    SELECT cohort_month, COUNT(*) AS cohort_customers
    FROM cohorts
    GROUP BY cohort_month
)
SELECT
    c.cohort_month,
    DATEDIFF('month', c.cohort_month, p.purchase_month) AS months_since_first_purchase,
    s.cohort_customers,
    COUNT(DISTINCT p.user_id)                           AS active_customers,
    COUNT(DISTINCT p.user_id) / s.cohort_customers::FLOAT AS retention_rate
FROM purchases p
JOIN cohorts c      USING (user_id)
JOIN cohort_size s  USING (cohort_month)
GROUP BY c.cohort_month, months_since_first_purchase, s.cohort_customers;
