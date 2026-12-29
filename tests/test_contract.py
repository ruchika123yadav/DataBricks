import tempfile
import unittest
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
from tools.check_inputs import check, CONTRACTS

class TestContract(unittest.TestCase):
    def test_required_columns(self):
        with tempfile.TemporaryDirectory() as t:
            for name, required in CONTRACTS.items():
                pq.write_table(pa.table({k:["sample"] for k in sorted(required)}),Path(t)/name)
            self.assertEqual(sum(check(t).values()),6)
            pq.write_table(pa.table({"wrong":[1]}),Path(t)/"orders_first.parquet")
            with self.assertRaises(ValueError):
                check(t)

