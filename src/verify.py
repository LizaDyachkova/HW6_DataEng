"""Check the ranked results and show S3 objects and Iceberg metadata."""
import csv
import json
import math
import os
from collections import Counter
from pathlib import Path

import pyarrow.fs as fs

from catalog_config import connect, ROOT, ENDPOINT, BUCKET

catalog=connect()
result=ROOT/"results"
gold=catalog.load_table("gold.skill_salary")
old_id=gold.refs()["hw3"].snapshot_id
old=gold.scan(snapshot_id=old_id).to_arrow().to_pylist()
current=gold.scan().to_arrow().to_pylist()
for size in (1,2,3):
    fields=[f"skill_{i}" for i in range(1,size+1)]
    selected=sorted((r for r in old if r["stack_size"]==size),
                    key=lambda r:(-r["vacancy_count"],*(r[f] for f in fields)))[:10]
    with (result/f"hw3_top{size}.csv").open() as f:
        expected=list(csv.DictReader(f))
    out=[]
    for rank,(got,want) in enumerate(zip(selected,expected),1):
        assert all(got[f]==want[f] for f in fields)
        assert got["vacancy_count"]==int(want["vacancy_count"])
        assert got["salary_count"]==int(want["salary_count"])
        assert math.isclose(got["median_salary"],float(want["median_salary"]),rel_tol=1e-12)
        out.append({"rank":rank,**{f:got[f] for f in fields},
                    "vacancy_count":got["vacancy_count"],"salary_count":got["salary_count"],
                    "median_salary":round(got["median_salary"],2)})
    with (result/f"spark_top{size}.csv").open("w",encoding="utf-8",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=list(out[0]));writer.writeheader();writer.writerows(out)
    print(f"size={size}: top-10 matches DuckDB by key, frequency, salary count and median")
key=lambda r:(r["stack_size"],r["skill_1"],r["skill_2"],r["skill_3"])
previous={key(r):r for r in old}
latest={key(r):r for r in current}
assert previous.keys()==latest.keys()
assert all(r["vacancy_count"]==latest[k]["vacancy_count"] and r["salary_count"]==latest[k]["salary_count"] for k,r in previous.items())
assert all(r["median_salary"] is None or r["median_salary"]==latest[k]["median_salary"] for k,r in previous.items())
print(f"Read by tag hw3={old_id}; current={gold.current_snapshot().snapshot_id}; both {len(old)} rows")
silver=catalog.load_table("silver.csharp_vacancies")
print("Silver partition spec:",silver.spec())
print("Silver partitions:")
for row in silver.inspect.partitions().to_pylist():
    print(json.dumps(row,default=str,ensure_ascii=False))
s3=fs.S3FileSystem(access_key=os.environ["RUSTFS_ACCESS_KEY"],secret_key=os.environ["RUSTFS_SECRET_KEY"],
                   region="us-east-1",endpoint_override=ENDPOINT,scheme="http")
files=[f for f in s3.get_file_info(fs.FileSelector(f"{BUCKET}/warehouse",recursive=True)) if f.type==fs.FileType.File]
with (ROOT/"logs"/"s3_objects.txt").open("w",encoding="utf-8") as stream:
    for f in sorted(files,key=lambda f:f.path):
        stream.write(f"{f.size:12d}  s3://{f.path}\n")
for layer in ("bronze","silver","gold"):
    subset=[f for f in files if f"/{layer}/" in f.path]
    print(f"S3 {layer}: objects={len(subset)}, bytes={sum(f.size for f in subset)}")
