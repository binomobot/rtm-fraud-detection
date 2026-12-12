-- Fraud monitoring views over the Gold decision table.
-- {catalog}, {schema} and {gold} are filled in by monitoring.py.

CREATE OR REPLACE VIEW {catalog}.{schema}.v_decision_breakdown AS
SELECT
  decision,
  COUNT(*) AS txn_count,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_transactions,
  ROUND(SUM(amount), 2) AS total_amount
FROM {gold}
GROUP BY decision;

CREATE OR REPLACE VIEW {catalog}.{schema}.v_fraud_rate AS
SELECT
  COUNT(*) AS total_transactions,
  SUM(CASE WHEN decision = 'APPROVE' THEN 1 ELSE 0 END) AS approved,
  SUM(CASE WHEN decision = 'REVIEW' THEN 1 ELSE 0 END) AS review,
  SUM(CASE WHEN decision = 'BLOCK' THEN 1 ELSE 0 END) AS blocked,
  ROUND(
    100.0 * SUM(CASE WHEN decision IN ('REVIEW', 'BLOCK') THEN 1 ELSE 0 END) / COUNT(*),
    2
  ) AS flagged_rate_pct
FROM {gold};

CREATE OR REPLACE VIEW {catalog}.{schema}.v_top_flagged_customers AS
SELECT
  customer_id,
  COUNT(*) AS total_transactions,
  SUM(CASE WHEN decision = 'BLOCK' THEN 1 ELSE 0 END) AS blocked,
  SUM(CASE WHEN decision = 'REVIEW' THEN 1 ELSE 0 END) AS review,
  ROUND(SUM(amount), 2) AS total_amount,
  MAX(risk_score) AS max_risk_score
FROM {gold}
GROUP BY customer_id
HAVING SUM(CASE WHEN decision IN ('REVIEW', 'BLOCK') THEN 1 ELSE 0 END) > 0
ORDER BY blocked DESC, review DESC, total_amount DESC;

CREATE OR REPLACE VIEW {catalog}.{schema}.v_top_flagged_merchants AS
SELECT
  merchant_category,
  COUNT(*) AS total_transactions,
  SUM(CASE WHEN decision = 'BLOCK' THEN 1 ELSE 0 END) AS blocked,
  SUM(CASE WHEN decision = 'REVIEW' THEN 1 ELSE 0 END) AS review,
  ROUND(SUM(amount), 2) AS total_amount
FROM {gold}
GROUP BY merchant_category
HAVING SUM(CASE WHEN decision IN ('REVIEW', 'BLOCK') THEN 1 ELSE 0 END) > 0
ORDER BY blocked DESC, review DESC, total_amount DESC;

CREATE OR REPLACE VIEW {catalog}.{schema}.v_reason_code_hits AS
SELECT
  reason,
  COUNT(*) AS hits,
  COUNT(DISTINCT txn_id) AS transactions,
  ROUND(SUM(amount), 2) AS total_amount
FROM {gold}
LATERAL VIEW explode(reason_codes) exploded AS reason
GROUP BY reason
ORDER BY hits DESC;
