-- Adapted from Apache Flink Playgrounds' PyFlink payment walkthrough.
-- Licensed under the Apache License, Version 2.0. See licenses/flink-playgrounds.txt.
-- This SQL adaptation uses deterministic inputs and writes aggregates to Kafka.
SET 'pipeline.name' = 'sentinel-staging-pilot';
SET 'execution.checkpointing.interval' = '3 s';
SET 'parallelism.default' = '1';

CREATE TABLE pilot_input (
  createTime STRING,
  orderId BIGINT,
  payAmount DECIMAL(12, 2),
  payPlatform INT,
  provinceId INT
) WITH (
  'connector' = 'kafka',
  'topic' = 'sentinel-pilot-input',
  'properties.bootstrap.servers' = 'kafka:29092',
  'properties.group.id' = 'sentinel-pilot-flink',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE pilot_output (
  province STRING,
  pay_amount DECIMAL(22, 2),
  PRIMARY KEY (province) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'sentinel-pilot-output',
  'properties.bootstrap.servers' = 'kafka:29092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO pilot_output
SELECT province, SUM(payAmount)
FROM (
  SELECT CASE provinceId
    WHEN 0 THEN 'Beijing'
    WHEN 1 THEN 'Shanghai'
    WHEN 2 THEN 'Hangzhou'
    WHEN 3 THEN 'Shenzhen'
    WHEN 4 THEN 'Jiangxi'
    WHEN 5 THEN 'Chongqing'
    WHEN 6 THEN 'Xizang'
  END AS province, payAmount
  FROM pilot_input
)
GROUP BY province;
