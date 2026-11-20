ALTER TABLE notification_deliveries ADD COLUMN river_job_id bigint;

---- create above / drop below ----

ALTER TABLE notification_deliveries DROP COLUMN river_job_id;
