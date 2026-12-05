SELECT event_date, COUNT(*)
FROM parquet.`s3a://warehouse/events/`
GROUP BY event_date
ORDER BY event_date;
