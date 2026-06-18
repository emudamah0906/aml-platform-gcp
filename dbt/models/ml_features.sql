{{ config(materialized='table') }}

-- Training-ready, labelled feature table (one row per customer).
SELECT
  t.customer_id,
  COUNT(*)                                    AS txn_count,
  COUNTIF(t.channel = 'cash')                 AS cash_count,
  ROUND(SUM(t.amount), 2)                     AS total_amount,
  ROUND(AVG(t.amount), 2)                     AS avg_amount,
  ROUND(MAX(t.amount), 2)                     AS max_amount,
  IFNULL(c.alert_count, 0)                    AS alert_count,
  IF(c.customer_id IS NULL, 0, 1)             AS label_has_alert
FROM {{ ref('stg_transactions') }} t
LEFT JOIN {{ ref('customer_risk_rating') }} c USING (customer_id)
GROUP BY t.customer_id, c.alert_count, c.customer_id
