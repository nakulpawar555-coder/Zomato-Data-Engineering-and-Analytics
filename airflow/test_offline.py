"""Offline simulations only. No credentials, network or data files needed."""
import runpy
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sdk = MagicMock()
sdk.task = lambda f: lambda: MagicMock()
with patch.dict(sys.modules, {"airflow.sdk":sdk, "pendulum": MagicMock()}):
    d = runpy.run_path(str(Path(__file__).with_name("dags") / "zomato_scheduled.py"))

T = "ZOMATO.RAW.ORDERS"
K = "orders/delta_20261223090000.csv"
cfg = dict(stage="ZOMATO.RAW.ZOMATO_S3_KEY_STAGE", format="ZOMATO.RAW.CSV_FMT", mode="merge",confirmed_url="s3://bucket/")


class Cursor:
    def __init__(self):
        self.sql = []
        self.files = [("s3://bucket/"+K, 200, "etag")]
        self.seen = []
        self.dupes = False

    def execute(self, sql, *params):
        self.sql.append(sql)
        self.rows = []
        if sql.startswith("DESC STAGE"):
            self.rows = [(None, "URL", None, "s3://bucket/")]
        elif sql.startswith("DESC FILE"):
            self.rows = [("TYPE", None, "CSV"),("SKIP_HEADER",None,"1")]
        elif sql.startswith("LIST"):
            self.rows = self.files
        elif sql.startswith("SELECT FILE_KEY"):
            self.rows = self.seen
        elif "HAVING" in sql and self.dupes:
            self.rows = [(1,)]

    def __iter__(self):
        return iter(self.rows)

    def fetchone(self):
        return next(iter(self.rows), None)

    def fetchall(self):
        return [(K,"LOADED",10,10,0,0)]


class Tests(unittest.TestCase):
    def setUp(self):
        self.c = Cursor()

    def test_preview(self):
        self.assertEqual(d["load"](self.c, dict(cfg,mode="preview"), [T]), 0)
        self.assertTrue(all(s.startswith(("DESC","LIST")) for s in self.c.sql))

    def test_new_and_updates(self):
        self.assertEqual(d["load"](self.c, cfg, [T]), 1)
        sql = self.c.sql[-2]
        self.assertIn("UPDATE ALL BY NAME",sql)
        self.assertIn("INSERT ALL BY NAME",sql)
        self.assertIn('t."ORDER_ID"=s."ORDER_ID"',sql)
        self.assertEqual(self.c.sql[-1],"COMMIT")

    def test_duplicate(self):
        self.c.dupes = True
        with self.assertRaises(ValueError):
            d["load"](self.c,cfg,[T])
        self.assertEqual(self.c.sql[-1],"ROLLBACK")

    def test_replay(self):
        self.c.seen = [(K,"etag",200,T)]
        self.assertEqual(d["load"](self.c,cfg,[T]),0)

    def test_changed(self):
        self.c.seen = [(K,"other",200,T)]
        with self.assertRaises(ValueError):
            d["load"](self.c,cfg,[T])

    def test_unexpected_path(self):
        self.c.files = [("s3://bucket/old.csv",100,"x")]
        with self.assertRaises(ValueError):
            d["load"](self.c,cfg,[T])

    def test_late(self):
        self.c.seen = [("orders/delta_20261224090000.csv","later",100,T)]
        with self.assertRaises(ValueError):
            d["load"](self.c,cfg,[T])

    def test_order(self):
        self.c.files.insert(0,("s3://bucket/orders/delta_20261224090000.csv",230,"etag2"))
        self.assertEqual(d["load"](self.c,cfg,[T]),2)
        copies = [s for s in self.c.sql if s.startswith("COPY INTO")]
        self.assertIn(K,copies[0])
        self.assertEqual(sum(s.startswith("MERGE INTO") for s in self.c.sql),2)

    def test_pending(self):
        self.c.files=[]
        self.c.fetchone = lambda: (1,)
        self.assertEqual(d["load"](self.c,cfg,[T]),-1)

if __name__ == "__main__":
    unittest.main()
