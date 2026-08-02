# Local Project Tracker

## Current Status

- Lakehouse project expanded from SQL-only batch flow toward the proposed architecture: SQL, API, and Kafka streaming.

## Completed

- Environment-aware Databricks workflow config.
- SQL Bronze ingestion notebook.
- API orders/products Bronze ingestion notebooks.
- Kafka orders streaming Bronze notebook.
- Silver orders transform now unions SQL, API, and Kafka Bronze order sources.
- Gold customer aggregation reads unified Silver orders.
- CI deploy script renders per-environment workflow parameters.

## Next Verification

- Done: compiled notebook Python scripts.
- Done: validated JSON configs.
- Done: reran deploy config rendering after API/Kafka workflow additions.
- Done: final Databricks workflow count is 6.
- Done: Kafka bootstrap parameter renders from `KAFKA_BOOTSTRAP_SERVERS`.
