#!/usr/bin/env python3
"""PySpark aggregation of Santa-2026 puzzle sources and instruction counts."""

from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    project_root = Path(__file__).resolve().parent.parent
    input_path = project_root / "Santa-2026" / "sources.csv"
    output_dir = project_root / "outputs" / "output_spark"
    output_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("Santa-2026-Source-Analysis")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = spark.read.csv(str(input_path), header=True, inferSchema=True)

        summary_df = (
            df.select(
                F.trim(F.col("source")).alias("source"),
                F.col("instructions").cast("int").alias("instructions"),
            )
            .filter(
                F.col("source").isNotNull()
                & (F.col("source") != "")
                & F.col("instructions").isNotNull()
            )
            .groupBy("source")
            .agg(
                F.count("*").alias("puzzle_count"),
                F.sum("instructions").alias("total_instructions"),
                F.round(F.avg("instructions"), 2).alias("avg_instructions"),
            )
            .orderBy("source")
        )

        summary_df.show(truncate=False)

        (
            summary_df.coalesce(1)
            .write.mode("overwrite")
            .option("header", "true")
            .option("sep", "\t")
            .csv(str(output_dir))
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
