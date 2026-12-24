"""Check seven real UTC partitions against their JSON sources after a backfill."""
from pathlib import Path
from datetime import date,timedelta
import json
import duckdb

def verify(first):
    db=duckdb.connect()
    partitions=[]
    for offset in range(7):
        day=first+timedelta(days=offset)
        raw=json.loads(Path(f"lake/raw/{day}.json").read_text())["data"]
        path=Path(f"lake/curated/day={day}/readings.parquet")
        values={row["from"]:row["intensity"] for row in raw}
        rows=db.execute("select start_utc,forecast,actual from read_parquet(?)",[str(path)]).fetchall()
        assert len(rows)==len(values)==48
        assert all((f,a)==(values[k]["forecast"],values[k]["actual"]) for k,f,a in rows)
        partitions.append(str(path))
    totals=db.execute("""select count(*),count(distinct start_utc),count(actual),
                          round(avg(abs_error),2) from read_parquet(?)""",[partitions]).fetchone()
    print("Rows, unique slots, observed, MAE:",totals)
    assert totals[:2]==(336,336)

if __name__=="__main__":
    verify(date(2024,2,1))
