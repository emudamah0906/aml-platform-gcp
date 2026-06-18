# AML Platform on GCP (Production-grade)

An anti-money-laundering data platform on Google Cloud that ingests transactions,
screens them against the **real OFAC sanctions list**, runs FINTRAC-style detection,
scores customer risk, prepares ML features, and feeds results **downstream to Oracle**.
Transforms are built with **dbt**; ingestion spans **batch, streaming, and event-driven**.

> **v2 (this repo)** is the production evolution of my simpler
> [`aml-monitoring-pipeline`](https://github.com/emudamah0906/aml-monitoring-pipeline) (v1).
> v1 used generated data and plain SQL; v2 adds **real OFAC data, dbt, Dataflow streaming
> from a live API, and an Oracle downstream**.

## Architecture
```
Real OFAC list + transactions ─► Cloud Storage
   live market API ─► Pub/Sub ─► Dataflow ─┐
   file feeds ─► Cloud Function ────────────┼─► BigQuery (raw)
                                            ▼
                          dbt models: staging → alerts → CRR → ML features
                                            ▼
                          Oracle (downstream transaction monitoring)
                   ⟲ Cloud Composer (orchestration)
```

## GCP / tools used
| Area | Tech |
|---|---|
| Warehouse | **BigQuery** |
| Transforms | **dbt** (staging → alerts → customer_risk_rating → ml_features) |
| Streaming | **Pub/Sub + Dataflow (Apache Beam)** |
| Event-driven | **Cloud Function** (file arrival → BigQuery) |
| Orchestration | **Cloud Composer (Airflow)** |
| Downstream | **Oracle** (Oracle XE) via the `oracledb` driver |
| Lake / landing | **Cloud Storage** |

## Detection rules
| Rule | Logic | Severity |
|---|---|---|
| LCTR | single cash transaction ≥ 10,000 | HIGH |
| Structuring | ≥ 3 sub-threshold cash txns by one customer in a day | HIGH |
| Sanctions | counterparty matches the **real OFAC SDN list** (~19k entities) | CRITICAL |
| High-risk geo | counterparty in a high-risk country | MEDIUM |

## Repo layout
```
data/build_data.py            # parse real OFAC SDN list + build transactions
dbt/                          # dbt project: models for staging/alerts/CRR/ml_features
streaming/market_stream.py    # live-API → Pub/Sub → Dataflow → BigQuery (see note below)
streaming/publish_market.py   # publishes a LIVE Coinbase feed to Pub/Sub
oracle/setup_and_load.sh      # Oracle XE on a VM; load alerts BigQuery → Oracle
dags/aml_platform_dbt_dag.py  # Composer DAG that runs dbt
```

## Notes (honest scope)
- **Streaming demo uses live market data, not AML transactions.** `streaming/` ingests a
  **live Coinbase API** feed to demonstrate real-time ingestion from a real external source
  (Pub/Sub → Dataflow → BigQuery). The AML-domain streaming (sanctions/large-cash screening)
  lives in the v1 project.
- **dbt is not installed inside Composer.** dbt-core pins an older `click` that conflicts with
  the Composer environment. The production pattern is to run dbt in an isolated container
  (KubernetesPodOperator / Cloud Run) triggered by Composer — which is why that pattern exists.
- **Data sourcing:** synthetic transactions are used because real bank data is confidential;
  in production this data is sourced via CDC (e.g., Datastream from Oracle), Pub/Sub, or file feeds.

## Results (sample run)
- 48k transactions, **19,040 real OFAC entities** screened
- 49 alerts (SANCTIONS 15 · LCTR 12 · HIGH_RISK_GEO 12 · STRUCTURING 10), real OFAC hits
- Alerts loaded downstream into Oracle `aml_alerts`
- Live market feed aggregated into BigQuery `market_metrics`
