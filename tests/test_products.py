"""Execute the same PySpark functions as the Databricks notebooks locally."""
import unittest
from decimal import Decimal
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from src.products.bronze import read_products
from src.products.silver import clean_products
from src.products.gold import category_metrics

ROOT = Path(__file__).resolve().parents[1]


class ProductTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("products-test")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.raw = read_products(cls.spark, str(ROOT / "products.csv"))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_full_snapshot(self):
        self.assertEqual(self.raw.count(), 1000)
        self.assertEqual(dict(self.raw.dtypes)["price"], "string")
        silver = clean_products(self.raw)
        self.assertEqual(silver.count(), 1000)
        self.assertEqual(dict(silver.dtypes)["price"], "decimal(12,2)")
        self.assertEqual(dict(silver.dtypes)["is_active"], "boolean")
        gold = category_metrics(silver).collect()
        self.assertEqual(len(gold), 5)
        self.assertTrue(all(r.product_count == 200 and r.currency == "EUR" for r in gold))
        self.assertEqual(sum(r.active_products for r in gold), 742)
        self.assertEqual(sum(r.stock_units for r in gold), 245735)
        self.assertEqual(sum(r.stock_retail_value for r in gold), Decimal("64453367.57"))

    def test_invalid_price(self):
        bad = self.raw.limit(1).withColumn("price", F.lit("-1"))
        with self.assertRaisesRegex(ValueError, "Invalid product"):
            clean_products(bad)

    def test_invalid_date_and_boolean(self):
        for name, value in [("created_at", "2026-02-31"), ("is_active", "maybe")]:
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "Invalid product"):
                clean_products(self.raw.limit(1).withColumn(name, F.lit(value)))

    def test_duplicate_identifier(self):
        row = self.raw.limit(1)
        with self.assertRaisesRegex(ValueError, "Duplicate product_id"):
            clean_products(row.unionByName(row))

    def test_empty_snapshot(self):
        with self.assertRaisesRegex(ValueError, "Empty product"):
            clean_products(self.raw.limit(0))
