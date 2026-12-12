-- One-time bootstrap for the Databricks Free Edition demo.
-- The job itself also creates tables and the Volume idempotently.

CREATE SCHEMA IF NOT EXISTS workspace.fraud_detection
  COMMENT 'RTM fraud detection free edition demo';

CREATE VOLUME IF NOT EXISTS workspace.fraud_detection.landing
  COMMENT 'JSON landing zone, checkpoints and demo code';
