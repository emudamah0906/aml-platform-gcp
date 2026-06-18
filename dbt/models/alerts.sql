{{ config(materialized='table') }}

-- All four AML detection rules, unioned into one alerts table.
WITH stg AS (
  SELECT * FROM {{ ref('stg_transactions') }}
),

-- aggregate first, then format (avoids nesting aggregates inside FORMAT)
struct_agg AS (
  SELECT customer_id, txn_date, COUNT(*) AS n, SUM(amount) AS total
  FROM stg
  WHERE channel = 'cash' AND amount BETWEEN 8000 AND 9999.99
  GROUP BY customer_id, txn_date
  HAVING COUNT(*) >= 3 AND SUM(amount) > 10000
),

lctr AS (
  SELECT
    GENERATE_UUID()             AS alert_id,
    customer_id, txn_date,
    'LCTR'                      AS rule_code,
    'HIGH'                      AS severity,
    FORMAT('cash %.2f', amount) AS detail,
    amount
  FROM stg
  WHERE channel = 'cash' AND amount >= 10000
),

structuring AS (
  SELECT
    GENERATE_UUID()             AS alert_id,
    customer_id, txn_date,
    'STRUCTURING'               AS rule_code,
    'HIGH'                      AS severity,
    FORMAT('%d cash txns totalling %.2f', n, total) AS detail,
    total                       AS amount
  FROM struct_agg
),

sanctions AS (
  SELECT
    GENERATE_UUID()             AS alert_id,
    s.customer_id, s.txn_date,
    'SANCTIONS'                 AS rule_code,
    'CRITICAL'                  AS severity,
    FORMAT('counterparty %s', s.counterparty_name) AS detail,
    s.amount
  FROM stg s
  JOIN {{ source('aml_raw', 'ofac_watchlist') }} w
    ON LOWER(s.counterparty_name) = LOWER(w.name)
),

high_risk AS (
  SELECT
    GENERATE_UUID()             AS alert_id,
    s.customer_id, s.txn_date,
    'HIGH_RISK_GEO'             AS rule_code,
    'MEDIUM'                    AS severity,
    FORMAT('country %s, amount %.2f', s.counterparty_country, s.amount) AS detail,
    s.amount
  FROM stg s
  JOIN {{ source('aml_raw', 'high_risk_countries') }} h
    ON s.counterparty_country = h.country_code
)

SELECT * FROM lctr
UNION ALL SELECT * FROM structuring
UNION ALL SELECT * FROM sanctions
UNION ALL SELECT * FROM high_risk
