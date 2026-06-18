{{ config(materialized='view') }}

-- Clean and type the raw transactions; add txn_date for day-based rules.
SELECT
  transaction_id,
  customer_id,
  txn_timestamp,
  DATE(txn_timestamp)            AS txn_date,
  CAST(amount AS FLOAT64)        AS amount,
  currency,
  LOWER(channel)                 AS channel,
  direction,
  counterparty_name,
  counterparty_country,
  customer_country
FROM {{ source('aml_raw', 'raw_transactions') }}
WHERE amount IS NOT NULL AND amount > 0
