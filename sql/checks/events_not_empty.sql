-- Échoue si aucun événement n'a été chargé pour la date du run.
SELECT COUNT(*) > 0
FROM staging.events
WHERE event_date = '{{ ds }}';
