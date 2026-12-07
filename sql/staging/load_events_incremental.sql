-- Charge les événements de la veille ({{ ds }} = date logique du run).
-- MERGE sur event_id : relancer le run ne crée pas de doublons.
MERGE INTO staging.events AS t
USING (
    SELECT event_id, session_id, user_id, event_type, event_timestamp,
           CAST(event_timestamp AS DATE) AS event_date, order_amount
    FROM raw.events
    WHERE event_type IN ('page_view', 'add_to_cart', 'purchase')
      AND CAST(event_timestamp AS DATE) = '{{ ds }}'
) AS s
ON t.event_id = s.event_id
WHEN NOT MATCHED THEN INSERT
    (event_id, session_id, user_id, event_type, event_timestamp, event_date, order_amount)
VALUES
    (s.event_id, s.session_id, s.user_id, s.event_type, s.event_timestamp, s.event_date, s.order_amount);
