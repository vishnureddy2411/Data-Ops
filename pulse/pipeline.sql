SET 'pipeline.name' = 'wikipedia-edit-pulse';
SET 'execution.checkpointing.interval' = '5 s';
SET 'table.exec.state.ttl' = '2 h';
SET 'parallelism.default' = '1';

CREATE TABLE edits (minute_epoch BIGINT, old_bytes BIGINT, new_bytes BIGINT) WITH (
  'connector' = 'kafka', 'topic' = 'pulse-edits',
  'properties.bootstrap.servers' = 'kafka:29092',
  'properties.group.id' = 'pulse-flink',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);
CREATE TABLE summaries (
  minute_epoch BIGINT, edits BIGINT, bytes_added BIGINT, bytes_removed BIGINT,
  PRIMARY KEY (minute_epoch) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka', 'topic' = 'pulse-summaries',
  'properties.bootstrap.servers' = 'kafka:29092',
  'key.format' = 'json', 'value.format' = 'json'
);
INSERT INTO summaries
SELECT minute_epoch, COUNT(*),
       SUM(GREATEST(new_bytes-old_bytes, CAST(0 AS BIGINT))),
       SUM(GREATEST(old_bytes-new_bytes, CAST(0 AS BIGINT)))
FROM edits GROUP BY minute_epoch;
