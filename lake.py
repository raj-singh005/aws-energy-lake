"""Build one UTC partition per day. All AWS writes are opt-in."""
import argparse
import json
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

import pyarrow as pa
import pyarrow.parquet as pq

API = "https://api.carbonintensity.org.uk/intensity/date"
ROOT = Path(__file__).resolve().parent
SCHEMA = pa.schema([("slot",pa.int32()), ("start_utc",pa.string()),
                    ("forecast",pa.int32()), ("actual",pa.int32()),
                    ("abs_error",pa.int32())])


def fetch(day):
    for n in range(3):
        try:
            with urlopen(f"{API}/{day.isoformat()}",timeout=20) as response:
                return json.load(response)
        except (URLError, TimeoutError) as err:
            if n == 2 or (isinstance(err, HTTPError) and err.code not in (429,500,502,503,504)):
                raise
            time.sleep(2**n)


def utc(value):
    dt = datetime.fromisoformat(value.replace("Z","+00:00"))
    if not dt.tzinfo:
        raise ValueError("Timezone required")
    return dt.astimezone(timezone.utc)


def partition(day, payload, previous=None):
    records = {}
    for row in payload["data"]:
        start, end = utc(row["from"]), utc(row["to"])
        if (start.date()!=day or start.minute%30 or start.second or start.microsecond
                or end-start != timedelta(minutes=30)):
            raise ValueError("Unexpected interval")
        slot = start.hour*2 + start.minute//30
        f, a = row["intensity"]["forecast"], row["intensity"]["actual"]
        if any(type(x)!=int or x<0 or x>2147483647 for x in ([f] if a is None else [f,a])):
            raise ValueError("Invalid intensity")
        if slot in records and records[slot] != (f,a):
            raise ValueError("Conflicting duplicate")
        records[slot] = (f,a)
    if len(records)!=48:
        raise ValueError(f"Incomplete UTC day: {len(records)} slots")
    prior = {}
    if previous is not None:
        old = pq.read_table(pa.BufferReader(previous)).to_pylist()
        if len(old)!=48 or any(not x["start_utc"].startswith(day.isoformat()+"T") for x in old):
            raise ValueError("Mismatched existing partition")
        prior = {x["slot"]:x["actual"] for x in old}
    rows = []
    for slot,(forecast,actual) in sorted(records.items()):
        if actual is None:
            actual = prior.get(slot)
        rows.append(dict(slot=slot,start_utc=f"{day}T{slot//2:02d}:{slot%2*30:02d}Z",
                         forecast=forecast,actual=actual,
                         abs_error=None if actual is None else abs(actual-forecast)))
    sink = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows,schema=SCHEMA),sink,compression="snappy")
    return sink.getvalue().to_pybytes()


def local(folder, day, payload):
    folder = Path(folder)
    raw = folder/"raw"/f"{day}.json"
    raw.parent.mkdir(exist_ok=True,parents=True)
    raw.write_text(json.dumps(payload))
    target = folder/"curated"/f"day={day}"/"readings.parquet"
    data = partition(day,payload,target.read_bytes() if target.exists() else None)
    target.parent.mkdir(exist_ok=True,parents=True)
    stage = target.with_suffix(".tmp")
    stage.write_bytes(data)
    stage.replace(target)
    return target


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start",type=date.fromisoformat,help="First date to retrieve from NESO")
    parser.add_argument("--days",type=int,default=1,choices=range(1,32))
    parser.add_argument("--bucket",help="Explicitly enable AWS writes to an existing dedicated bucket")
    parser.add_argument("--query",action="store_true",help="Also submit a billable Athena query")
    args = parser.parse_args()
    if args.query and not args.bucket:
        parser.error("--query requires --bucket")
    if not args.start and args.days!=1:
        parser.error("Set --start for a range")
    first = args.start or date(2026,12,24)
    for offset in range(args.days):
        if offset:
            time.sleep(1)
        day = first+timedelta(days=offset)
        payload = fetch(day) if args.start else json.loads((ROOT/"sample.json").read_text())
        if args.bucket:
            from cloud import publish
            print(publish(args.bucket,day,payload))
        else:
            print(local("lake",day,payload))
    if args.bucket:
        if args.query:
            from cloud import query
            print(query(args.bucket,first,day))
    else:
        import duckdb
        db = duckdb.connect()
        db.execute("CREATE VIEW grid_readings AS SELECT * FROM read_parquet('lake/curated/day=*/*.parquet',hive_partitioning=true,hive_types={'day': VARCHAR})")
        print(db.execute((ROOT/"report.sql").read_text().format(first=first,last=day)).fetchall())


if __name__ == "__main__":
    main()
