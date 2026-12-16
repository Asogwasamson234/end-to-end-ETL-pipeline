"""Extract cryptocurrency prices from an API and write raw JSON to S3."""

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import requests

API_URL = "https://api.coingecko.com/api/v3/simple/price"
ASSETS = ("bitcoin", "ethereum", "solana")


def fetch_market_data(session: requests.Session | None = None) -> dict:
    session = session or requests.Session()
    response = session.get(
        API_URL,
        params={
            "ids": ",".join(ASSETS),
            "vs_currencies": "usd",
            "include_last_updated_at": "true",
        },
        timeout=30,
    )
    response.raise_for_status()
    return response.json()


def raw_object_key(extracted_at: datetime, prefix: str = "raw") -> str:
    extracted_at = extracted_at.astimezone(timezone.utc)
    date = extracted_at.strftime("%Y-%m-%d")
    timestamp = extracted_at.strftime("%Y%m%dT%H%M%SZ")
    return f"{prefix}/year={extracted_at.year}/month={extracted_at.month:02d}/day={extracted_at.day:02d}/{timestamp}.json"


def upload_to_s3(
    payload: dict,
    bucket: str,
    extracted_at: datetime | None = None,
    prefix: str = "raw",
    endpoint_url: str | None = None,
    region_name: str | None = None,
) -> str:
    extracted_at = extracted_at or datetime.now(timezone.utc)
    key = raw_object_key(extracted_at, prefix)
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        region_name=region_name or os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    )
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload).encode("utf-8"),
        ContentType="application/json",
    )
    return f"s3://{bucket}/{key}"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET", "data-lake"))
    parser.add_argument("--prefix", default=os.getenv("S3_RAW_PREFIX", "raw"))
    parser.add_argument("--endpoint-url", default=os.getenv("S3_ENDPOINT_URL"))
    parser.add_argument("--region", default=os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
    parser.add_argument("--output-dir", help="Optional local directory instead of S3")
    args = parser.parse_args()

    payload = fetch_market_data()
    extracted_at = datetime.now(timezone.utc)

    if args.output_dir:
        key = raw_object_key(extracted_at, args.prefix)
        destination = Path(args.output_dir) / key
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(payload), encoding="utf-8")
        print(destination)
    else:
        print(
            upload_to_s3(
                payload,
                bucket=args.bucket,
                extracted_at=extracted_at,
                prefix=args.prefix,
                endpoint_url=args.endpoint_url,
                region_name=args.region,
            )
        )


if __name__ == "__main__":
    main()
