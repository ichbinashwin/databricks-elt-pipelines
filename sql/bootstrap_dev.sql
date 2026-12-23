-- Execute only in your learning workspace as an authorized identity.
-- The existing product.bronze.products notebook/table is untouched.
CREATE CATALOG IF NOT EXISTS product_dev;
CREATE SCHEMA IF NOT EXISTS product_dev.bronze;
CREATE SCHEMA IF NOT EXISTS product_dev.silver;
CREATE SCHEMA IF NOT EXISTS product_dev.gold;
CREATE VOLUME IF NOT EXISTS product_dev.bronze.raw;
