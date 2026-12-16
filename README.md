# End-to-End Batch ETL Pipeline

An end-to-end batch pipeline that extracts cryptocurrency market data from an API, stores raw JSON in object storage, transforms it with Apache Spark, and loads analytics-ready data into Amazon Redshift.

## Stack

- **Python** for API extraction and Redshift loading
- **Apache Airflow** for daily scheduling and orchestration
- **Apache Spark** for data transformation
- **AWS S3** for raw and processed data (MinIO is included for local development)
- **Amazon Redshift** for analytics

## Architecture

```text
CoinGecko API
     |
     v
Python extractor --> S3 / raw/year=.../...
                          |
                          v
                    Spark transform
                          |
                          v
                 S3 / processed/date=...
                          |
                          v
                   Redshift COPY
                          |
                          v
                    Analytics table
```

## Project Structure

```text
dags/                     Airflow DAG
src/
  api_extract.py          API to S3 extraction
  transform_spark.py      Raw JSON to analytics Parquet
  redshift_load.py        Redshift COPY and merge
sql/redshift_setup.sql    Redshift schema and sample queries
docker/                   Spark and local service configuration
tests/                    Unit tests
docker-compose.yml        Local development services
.env.example
requirements.txt
```

## Quick Start

1. Copy the environment file:

   ```bash
   cp .env.example .env
   ```

2. Start the local services:

   ```bash
   docker compose up -d
   ```

3. Run the extraction with MinIO:

   ```bash
   pip install -r requirements.txt
   python src/api_extract.py --endpoint-url http://localhost:9000
   ```

4. Open Airflow at `http://localhost:8080` and enable the `end_to_end_etl_pipeline` DAG.

## AWS Configuration

Set these values in `.env` or your Airflow connection:

- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY`
- `AWS_DEFAULT_REGION`
- `S3_BUCKET`
- `REDSHIFT_HOST`
- `REDSHIFT_PORT`
- `REDSHIFT_DATABASE`
- `REDSHIFT_USER`
- `REDSHIFT_PASSWORD`
- `REDSHIFT_IAM_ROLE`

Create the Redshift table and staging objects with `sql/redshift_setup.sql`.

## Data Flow

The extractor calls the CoinGecko API and writes immutable raw JSON partitioned by extraction date and timestamp. Spark reads that JSON, normalizes the asset fields, adds derived fields, and writes Parquet. The Redshift loader copies the Parquet batch into a staging table, then merges it into the final analytics table to avoid duplicate records.

## Running Tests

```bash
pytest -q
```
