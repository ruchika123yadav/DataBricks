"""Validate the expected Parquet schema locally without Databricks."""
import argparse
from pathlib import Path
import pyarrow.parquet as pq

CONTRACTS = {
    "customer_first.parquet": {"customer_id","city","state"},
    "customers_second.parquet": {"customer_id","city","state"},
    "orders_first.parquet": {"order_id","customer_id","product_id","order_date","quantity","total_amount"},
    "orders_second.parquet": {"order_id","customer_id","product_id","order_date","quantity","total_amount"},
    "products_first.parquet": {"product_id","product_name","category","brand","price"},
    "products_second.parquet": {"product_id","product_name","category","brand","price"},
}

def check(root):
    result = {}
    for filename, required in CONTRACTS.items():
        file = pq.ParquetFile(Path(root)/filename)
        missing = required - set(file.schema_arrow.names)
        if missing:
            raise ValueError(f"{filename}: missing {sorted(missing)}")
        result[filename] = file.metadata.num_rows
    return result

if __name__ == "__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--source",default=".")
    a=p.parse_args()
    for name,count in check(a.source).items():
        print(f"{name}: {count} rows")

