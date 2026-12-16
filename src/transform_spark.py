"""Transform raw CoinGecko JSON with Apache Spark."""

import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_spark_session(app_name: str = "market-data-etl") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def transform(spark: SparkSession, input_path: str):
    raw = spark.read.json(input_path)

    asset_columns = [
        F.struct(
            F.lit(asset).alias("asset"),
            F.col(f"`{asset}`.usd").cast("decimal(18,4)").alias("price_usd"),
            F.col(f"`{asset}`.last_updated_at").cast("timestamp").alias("source_updated_at"),
        )
        for asset in ("bitcoin", "ethereum", "solana")
    ]

    return (
        raw.select(F.explode(F.array(*asset_columns)).alias("record"))
        .select("record.*")
        .where("price_usd is not null")
        .withColumn("extracted_at", F.current_timestamp())
        .withColumn("batch_date", F.to_date("extracted_at"))
        .withColumn("processing_date", F.current_date())
        .dropDuplicates(["asset", "source_updated_at"])
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    spark = create_spark_session()
    transformed = transform(spark, args.input)
    transformed.write.mode("overwrite").partitionBy("processing_date").parquet(args.output)
    spark.stop()


if __name__ == "__main__":
    main()
