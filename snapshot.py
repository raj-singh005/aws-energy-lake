"""Read partitioned Parquet into a portable half-hour reporting snapshot."""
from pathlib import Path
import json
import duckdb


def snapshot(folder="lake/curated"):
    days={}
    for file in sorted(Path(folder).glob("day=*/readings.parquet")):
        day=file.parent.name[4:]
        records=duckdb.connect().execute(
            "select slot, forecast, actual from read_parquet(?) order by slot",[str(file)]).fetchall()
        if [r[0] for r in records]!=list(range(48)):
            raise ValueError("Expected exactly 48 distinct half-hour intervals")
        days[day]=[[f,a] for _,f,a in records]
    if not days:
        raise ValueError("Run lake.py to create a partition first")
    return days


if __name__=="__main__":
    days=snapshot()
    Path("days.json").write_text(json.dumps(days,separators=(",",":")))
    for day,rows in days.items():
        print("Daily comparison",day,json.dumps(rows,separators=(",",":")))
