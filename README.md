# Databricks Products ELT

A synthetic-data learning lab, not a production deployment. It extends the original
`bronze_product.ipynb` (which reads a fixed Volume and writes `product.bronze.products`).
The original notebook, `products.csv` and `data.csv` are unchanged.

## Data flow

```mermaid
flowchart LR
  CSV[products.csv in Unity Catalog Volume] --> B[Bronze: raw snapshot]
  B --> S[Silver: typed and validated products]
  S --> G[Gold: category / currency metrics]
  G --> BI[SQL reports]
```

| Layer | Table within target catalog | Behavior |
|---|---|---|
| Bronze | bronze.products | Raw strings plus source path and ingestion time |
| Silver | silver.products | Cast fields, validate required values, IDs, prices, stock, dates and booleans; reject duplicate IDs/SKUs |
| Gold | gold.product_category_metrics | Count, availability, stock units, average list price and retail stock value grouped by category and currency |

The input is a full snapshot of 1,000 synthetic products. No transaction data is present:
stock retail value is not sales revenue, inventory cost or profit. The provided dataset
should yield five Gold rows, 742 active products, 245,735 stock units and EUR 64,453,367.57
in retail stock value (including inactive products). Currency codes are syntactically checked,
not validated against a currency reference table.

Each successful task overwrites its own Delta table. A bad Silver snapshot fails the job
before Silver is overwritten and prevents Gold from running. There is no cross-table
transaction, quarantine, incremental ingestion, historical preservation or automatic rollback.
Run only against disposable synthetic data; do not run the old notebook as part of this job.

## Logical environments

Free Edition supports only one workspace/metastore and serverless compute. The three
targets share that workspace but use different catalogs, jobs, volumes and bundle paths.
This is logical separation, not a production security boundary. Do not use real production data.

| Target | Catalog | Example input |
|---|---|---|
| dev (default) | product_dev | /Volumes/product_dev/bronze/raw/products.csv |
| stage | product_stage | /Volumes/product_stage/bronze/raw/products.csv |
| live (simulation only) | product_live | /Volumes/product_live/bronze/raw/products.csv |

There is one shared DEV job/table set per deploying user; concurrent branches may overwrite
one another's code or data. Deploy/run one branch at a time for the lab. Before automating,
add branch previews, stable deployment identities and per-target permissions. Different
deploying users get different bundle paths, but share the same target tables.

## Run locally (no Databricks credentials)

Python 3.12 and Java 17 or 21 required. From the repository root:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m compileall -q src tests
SPARK_LOCAL_IP=127.0.0.1 python -m unittest discover -s tests -v
```

Tests exercise the actual Spark transformations against the committed CSV and invalid
records, plus offline YAML topology checks. They don't exercise Delta writes, Unity
Catalog permissions, Databricks runtime or the full bundle CLI schema.

## First Databricks DEV run (manual)

1. In your Free Edition workspace SQL editor, run `sql/bootstrap_dev.sql` as a user
   authorized to create catalogs, schemas, volumes and tables. If catalog creation
   is unavailable, stop and adapt the variable and script allowlists intentionally.
2. Upload the repository's `products.csv` via Catalog Explorer to
   `/Volumes/product_dev/bronze/raw/products.csv`.
3. Install the current Databricks CLI. Try interactive OAuth from your own machine
   using your actual workspace URL (not a committed URL/token). Free Edition
   authentication capabilities must be confirmed for your account.

```bash
databricks auth login --host https://YOUR-WORKSPACE-HOST --profile product-lab
databricks bundle validate -t dev -p product-lab
databricks bundle deploy -t dev -p product-lab
databricks bundle run -t dev -p product-lab products_elt
```

If CLI login or bundle deployment is unavailable, import the three source-format Python
notebooks in the workspace, create a serverless Job with Bronze -> Silver -> Gold tasks,
and supply the `catalog=product_dev` notebook parameter to each. Run manually.

Verify in SQL:

```sql
SELECT count(*) FROM product_dev.bronze.products;
SELECT count(*) FROM product_dev.silver.products;
SELECT * FROM product_dev.gold.product_category_metrics ORDER BY category, currency;
```

Only DEV bootstrap SQL is provided. If you later want STAGE or simulated LIVE, repeat
the bootstrap with the respective catalog name and upload synthetic data to its own Volume.
No job has a schedule; deployment installs job definitions, while running processes data.
The serverless-only Free Edition is quota-limited; a successful local test does not imply
workspace compatibility.

## Extended GitFlow and CI foundation

`.github/workflows/products-ci.yml` runs syntax checks and local Spark tests on relevant
pushes and PRs. It deliberately deploys nothing, has no environment credentials and
needs no Databricks access.

Planned deployment eligibility (not enforced by this CI-only workflow):

| Branch | DEV | STAGE | LIVE |
|---|---|---|---|
| feature/* | Yes | No | No |
| release/* / hotfix/* | Yes | After DEV passes | After STAGE and approval |
| main | No | No | Approved, previously tested artifact only |
| develop | No | No | No |
| pull request | No | No | No |

Next step: confirm supported noninteractive authentication and serverless Jobs in the
workspace before enabling CD. For a paid enterprise workspace, use separate service
principals/workload identity federation, protected GitHub environments, required reviewers,
branch restrictions, pinned Action SHAs, immutable artifact promotion with STAGE evidence,
and separate workspaces/storage. Do not allow arbitrary main commits to bypass STAGE.
No secrets, automatic deployments or LIVE runs are configured here.

## References 

- [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Bundle configuration examples (serverless notebook jobs)](https://docs.databricks.com/aws/en/dev-tools/bundles/examples)
- [Databricks CLI authentication](https://docs.databricks.com/aws/en/dev-tools/cli/authentication)
