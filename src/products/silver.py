# Databricks notebook source
"""Transform raw products into a typed, validated product dimension."""
from pyspark.sql import functions as F


def clean_products(raw):
    # Trim text and normalize case before applying strict validation.
    cleaned = raw.select(
        F.expr("try_cast(trim(product_id) as bigint)").alias("product_id"),
        F.trim("sku").alias("sku"),
        F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"),
        F.trim("brand").alias("brand"),
        F.expr("try_cast(trim(price) as decimal(12,2))").alias("price"),
        F.upper(F.trim("currency")).alias("currency"),
        F.expr("try_cast(trim(stock_quantity) as int)").alias("stock_quantity"),
        F.trim("supplier_country").alias("supplier_country"),
        F.when(F.lower(F.trim("is_active")) == "true", F.lit(True))
         .when(F.lower(F.trim("is_active")) == "false", F.lit(False)).alias("is_active"),
        F.expr("try_cast(trim(created_at) as date)").alias("created_at"),
        "_ingested_at", "_source_file",
        F.trim("price").alias("_raw_price"),
        F.trim("created_at").alias("_raw_date"),
    )

    # Reject the entire snapshot on invalid rows instead of silently losing data.
    # Price allows at most two decimal places; dates must be ISO YYYY-MM-DD.
    required = ["product_id", "sku", "product_name", "category", "brand",
                "price", "currency", "stock_quantity", "supplier_country",
                "is_active", "created_at"]
    valid = F.lit(True)
    for name in required:
        valid = valid & F.col(name).isNotNull()
    for name in ["sku", "product_name", "category", "brand", "supplier_country"]:
        valid = valid & (F.length(F.col(name)) > 0)
    valid = (valid & (F.col("product_id") > 0) & (F.col("price") >= 0)
             & (F.col("stock_quantity") >= 0)
             & F.col("currency").rlike("^[A-Z]{3}$")
             & F.col("_raw_price").rlike(r"^[0-9]+(\.[0-9]{1,2})?$")
             & F.col("_raw_date").rlike(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"))
    if not cleaned.take(1):
        raise ValueError("Empty product snapshot")
    if cleaned.filter(~F.coalesce(valid, F.lit(False))).take(1):
        raise ValueError("Invalid product record; inspect Bronze before retrying")

    # Duplicate identifiers are rejected (even exact duplicates) to avoid
    # arbitrary selection when two source records disagree.
    for key in ["product_id", "sku"]:
        if cleaned.groupBy(key).count().filter(F.col("count") > 1).take(1):
            raise ValueError(f"Duplicate {key}; correct the source snapshot")

    return cleaned.drop("_raw_price", "_raw_date").withColumn(
        "stock_retail_value", (F.col("price") * F.col("stock_quantity")).cast("decimal(22,2)")
    )


if __name__ == "__main__":
    dbutils.widgets.text("catalog", "")
    catalog = dbutils.widgets.get("catalog")
    if catalog not in {"product_dev", "product_stage", "product_live"}:
        raise ValueError("Select an explicit product environment catalog")
    raw = spark.table(f"{catalog}.bronze.products")
    clean_products(raw).write.format("delta").mode("overwrite").saveAsTable(
        f"{catalog}.silver.products"
    )
