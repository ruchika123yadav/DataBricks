# Azure Databricks | Retail Lakehouse

A practical medallion pipeline for the repository's existing customers, orders and products Parquet batches.

![Retail lakehouse flow](docs/architecture.svg)

## What it implements
- **Bronze:** read both batches and retain batch provenance using an explicit column allowlist
- **Silver:** choose the latest batch per key, reject invalid orders and unmatched customer/product keys
- **Gold:** aggregate monthly sales by product category and customer state
- Delta table writes and row reconciliation; original managed/external table learning notebooks are retained

## Run in Databricks
1. Upload the six customer/order/product Parquet files to a Unity Catalog Volume or accessible ADLS path.
2. Import `notebooks/retail_medallion.py` as a Databricks source notebook. Set the `source_path`, `catalog` and `schema` widgets, then run all cells on a Spark/Delta-enabled cluster.
3. Execute `sql/analytics.sql` with the target catalog/schema selected.

This is a full-refresh teaching pipeline with batch precedence, not streaming CDC. Customer names and emails are not retained in output tables.

## Local input contract check
```bash
pip install -r requirements.txt
python -m tools.check_inputs
python -m unittest discover -s tests -v
```

The local contract checks Parquet schemas; execution of the notebook requires a configured Databricks workspace. No cloud deployment is asserted.

*Portfolio learning project; refined with AI assistance.*

