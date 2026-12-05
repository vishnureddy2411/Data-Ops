SET 'pipeline.name' = 'sentinel-wikimedia-pilot';
SET 'execution.checkpointing.interval' = '3 s';
SET 'parallelism.default' = '1';

CREATE TABLE pilot_input (old_bytes BIGINT, new_bytes BIGINT) WITH (
  'connector' = 'kafka',
  'topic' = 'sentinel-pilot-input',
  'properties.bootstrap.servers' = 'kafka:29092',
  'properties.group.id' = 'sentinel-pilot-flink',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);
CREATE TABLE pilot_output (
  category STRING,
  total_bytes BIGINT,
  edit_count BIGINT,
  PRIMARY KEY (category) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'sentinel-pilot-output',
  'properties.bootstrap.servers' = 'kafka:29092',
  'key.format' = 'json',
  'value.format' = 'json'
);
INSERT INTO pilot_output
SELECT category, SUM(byte_change), COUNT(*)
FROM (
  SELECT CASE WHEN new_bytes > old_bytes THEN 'growth'
              WHEN new_bytes < old_bytes THEN 'shrink'
              ELSE 'unchanged' END AS category,
         ABS(new_bytes - old_bytes) AS byte_change
  FROM pilot_input
)
GROUP BY category;
