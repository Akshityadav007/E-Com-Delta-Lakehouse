# E-Commerce Delta Lake Pipeline (DEV -> UAT -> PROD)

This project is a fully versioned, multi-environment Databricks pipeline with CI/CD.
- DEV -> manual updates
- UAT & PROD -> auto-updated only via PR merges
- Workflow deployment controlled by `config/databricks_config.json`
- Version handled inside `config/config.json`

It is the Databricks/Delta Lake sub-project for the Airflow ingestion project. Airflow lands SQL extracts as CSV files and API extracts as JSON files, while Kafka/Redpanda supplies streaming order events. These Databricks jobs build the Bronze, Silver, and Gold Delta layers.

## Branch Strategy
- feature/* -> dev (PR required)
- dev -> uat (PR)
- uat -> prod (PR, approval required)

## Folders
- `notebooks/` - Databricks notebooks for Bronze, Silver, and Gold processing.
- `src/` - reusable Spark helpers.
- `config/` - environment and workflow configuration.
- `ci-cd/deploy.py` - deploy script used by GitHub Actions.
- `.github/workflows/deploy.yml` - branch-aware deployment workflow.

## Pipeline Layers

| Layer | Notebook | Output |
| --- | --- | --- |
| Bronze | `notebooks/bronze/ingest_orders.py` | Raw SQL orders Delta table with source file and ingestion metadata. |
| Bronze | `notebooks/bronze/ingest_api_orders.py` | Raw API orders Delta table. |
| Bronze | `notebooks/bronze/ingest_api_products.py` | Raw API products Delta table. |
| Bronze | `notebooks/bronze/stream_kafka_orders.py` | Streaming Kafka order events Delta table with checkpointing. |
| Silver | `notebooks/silver/transform_orders.py` | Deduplicated and validated orders from SQL, API, and Kafka sources. |
| Gold | `notebooks/gold/aggregate_orders.py` | Customer-level order metrics for reporting. |

## Configuration

`config/databricks_config.json` defines `dev`, `uat`, and `prod` environments. Each environment controls:

- `base_path`: Databricks Repos notebook path.
- `database`: target database/schema name.
- `storage_root`: root DBFS or mounted cloud path for that environment.
- `kafka_bootstrap_servers`: Kafka broker address used by the streaming Bronze job.
- `kafka_orders_topic`: Kafka topic for order events.

The workflow parameters are rendered from those environment values. Set `DATABRICKS_REPO_OWNER` as a GitHub Actions variable when the Databricks Repo owner is not `akshit-projects@outlook.com`.
Set `KAFKA_BOOTSTRAP_SERVERS` as a GitHub Actions variable for UAT/PROD streaming deployments.

## Deploy Manually

```bash
pip install -r requirements.txt
python ci-cd/deploy.py "$DATABRICKS_HOST" "$DATABRICKS_TOKEN" dev
```

Use `dev`, `uat`, or `prod` as the third argument.

## GitHub Secrets

Each protected GitHub environment should define:

- `DATABRICKS_HOST`
- `DATABRICKS_TOKEN`

Optional repository/environment variable:

- `DATABRICKS_REPO_OWNER`
- `KAFKA_BOOTSTRAP_SERVERS`
