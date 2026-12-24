import copy
import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
import duckdb
from lake import ROOT, local, partition

DAY = date(2026,12,24)


class Lake(unittest.TestCase):
    def setUp(self):
        self.payload=json.loads((ROOT/"sample.json").read_text())
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path=Path(folder.name)

    def test_replay_and_report(self):
        for _ in range(2):
            local(self.path,DAY,self.payload)
        paths=list(self.path.rglob("*.parquet"))
        self.assertEqual(len(paths),1)
        db=duckdb.connect()
        db.read_parquet(str(paths[0]),hive_partitioning=True).create_view("grid_readings")
        sql=(ROOT/"report.sql").read_text().format(first=DAY,last=DAY)
        self.assertEqual(db.execute(sql).fetchone()[1:],(48,28,20,47.75,4.46))

    def test_invalid_day_preserves_output(self):
        file=local(self.path,DAY,self.payload)
        original=file.read_bytes()
        self.payload["data"].pop()
        with self.assertRaises(ValueError):
            local(self.path,DAY,self.payload)
        self.assertEqual(file.read_bytes(),original)

    def test_duplicate_conflict(self):
        extra=copy.deepcopy(self.payload["data"][0])
        self.payload["data"].append(extra)
        partition(DAY,self.payload)
        extra["intensity"]["forecast"]+=1
        with self.assertRaises(ValueError):
            partition(DAY,self.payload)

    def test_late_actual_survives_replay(self):
        correction=copy.deepcopy(self.payload)
        correction["data"][-1]["intensity"]["actual"]=0
        local(self.path,DAY,correction)
        path=local(self.path,DAY,self.payload)
        self.assertEqual(duckdb.connect().execute("select count(actual) from read_parquet(?)",[str(path)]).fetchone(),(29,))
