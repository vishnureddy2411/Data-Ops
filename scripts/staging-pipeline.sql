SET 'pipeline.name' = 'sentinel-staging-pilot';
SET 'execution.checkpointing.interval' = '3 s';
SET 'parallelism.default' = '1';

CREATE TABLE pilot_input (payload STRING) WITH (
  'connector' = 'kafka',
  'topic' = 'sentinel-pilot-input',
  'properties.bootstrap.servers' = 'kafka:29092',
  'properties.group.id' = 'sentinel-pilot-flink',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'raw'
);
CREATE TABLE pilot_output (payload STRING) WITH (
  'connector' = 'kafka',
  'topic' = 'sentinel-pilot-output',
  'properties.bootstrap.servers' = 'kafka:29092',
  'sink.delivery-guarantee' = 'at-least-once',
  'format' = 'raw'
);
INSERT INTO pilot_output SELECT payload FROM pilot_input;
