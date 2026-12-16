"""Copy transformed Parquet data from S3 into Amazon Redshift."""

import argparse
import os

import psycopg2


MERGE_SQL = """
BEGIN;

CREATE TEMP TABLE staging_market_prices
(LIKE market_prices);

COPY staging_market_prices
FROM %(s3_uri)s
IAM_ROLE %(iam_role)s
FORMAT AS PARQUET;

DELETE FROM market_prices
USING staging_market_prices
WHERE market_prices.asset = staging_market_prices.asset
  AND market_prices.source_updated_at = staging_market_prices.source_updated_at;

INSERT INTO market_prices
SELECT * FROM staging_market_prices;

COMMIT;
"""


def load(
    s3_uri: str,
    iam_role: str,
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
) -> None:
    connection = psycopg2.connect(
        host=host,
        port=port,
        dbname=database,
        user=user,
        password=password,
        sslmode="require",
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute(MERGE_SQL, {"s3_uri": s3_uri, "iam_role": iam_role})
        connection.commit()
    finally:
        connection.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--s3-uri", required=True)
    parser.add_argument("--iam-role", default=os.getenv("REDSHIFT_IAM_ROLE"))
    parser.add_argument("--host", default=os.getenv("REDSHIFT_HOST"))
    parser.add_argument("--port", type=int, default=int(os.getenv("REDSHIFT_PORT", "5439")))
    parser.add_argument("--database", default=os.getenv("REDSHIFT_DATABASE"))
    parser.add_argument("--user", default=os.getenv("REDSHIFT_USER"))
    parser.add_argument("--password", default=os.getenv("REDSHIFT_PASSWORD"))
    args = parser.parse_args()

    missing = [
        name
        for name, value in (
            ("host", args.host),
            ("database", args.database),
            ("user", args.user),
            ("password", args.password),
            ("IAM role", args.iam_role),
        )
        if not value
    ]
    if missing:
        raise SystemExit(f"Missing required configuration: {', '.join(missing)}")

    load(
        s3_uri=args.s3_uri,
        iam_role=args.iam_role,
        host=args.host,
        port=args.port,
        database=args.database,
        user=args.user,
        password=args.password,
    )


if __name__ == "__main__":
    main()
