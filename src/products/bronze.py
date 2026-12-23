# Databricks notebook source
"""Extract and load a complete product snapshot without casting source fields."""
from pyspark.sql import functions as F

PRODUCT_COLUMNS = [
    "product_id", "sku", "product_name", "category", "brand", "price",
    "currency", "stock_quantity", "supplier_country", "is_active", "created_at",
]


def read_products(spark, source):
    # Keep raw values as strings and fail on malformed CSV records.
    raw = spark.read.option("header", True).option("mode", "FAILFAST").csv(source)
    if raw.columns != PRODUCT_COLUMNS:
        raise ValueError(f"Unexpected CSV header: {raw.columns}")
    if not raw.take(1):
        raise ValueError("Empty product snapshot")
    return raw.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.lit(source)
    )


if __name__ == "__main__":
    # No default catalog: running without explicit parameters fails safely.
    dbutils.widgets.text("catalog", "")
    catalog = dbutils.widgets.get("catalog")
    if catalog not in {"product_dev", "product_stage", "product_live"}:
        raise ValueError("Select an explicit product environment catalog")
    source = f"/Volumes/{catalog}/bronze/raw/products.csv"
    # Snapshot overwrite is intentional for the synthetic learning dataset.
    read_products(spark, source).write.format("delta").mode("overwrite").saveAsTable(
        f"{catalog}.bronze.products"
    )
