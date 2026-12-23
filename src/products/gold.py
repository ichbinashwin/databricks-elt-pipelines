# Databricks notebook source
"""Publish business-ready product catalogue and inventory metrics."""
from pyspark.sql import functions as F


def category_metrics(products):
    # Currency is part of the grouping: never add EUR to USD, for example.
    # Stock retail value = list price x units on hand, NOT revenue or cost.
    return products.groupBy("category", "currency").agg(
        F.count("*").alias("product_count"),
        F.sum(F.col("is_active").cast("long")).alias("active_products"),
        F.sum(F.when(F.col("is_active") & (F.col("stock_quantity") > 0), 1)
              .otherwise(0)).alias("available_products"),
        F.sum("stock_quantity").alias("stock_units"),
        F.sum("stock_retail_value").alias("stock_retail_value"),
        F.round(F.avg("price"), 2).alias("average_price"),
    )


if __name__ == "__main__":
    dbutils.widgets.text("catalog", "")
    catalog = dbutils.widgets.get("catalog")
    if catalog not in {"product_dev", "product_stage", "product_live"}:
        raise ValueError("Select an explicit product environment catalog")
    products = spark.table(f"{catalog}.silver.products")
    category_metrics(products).write.format("delta").mode("overwrite").saveAsTable(
        f"{catalog}.gold.product_category_metrics"
    )
