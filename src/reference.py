"""Recompute HW3 frequencies and salary medians independently with the original DuckDB SQL."""
import argparse
import csv
import json
from pathlib import Path

import duckdb

ROOT=Path(__file__).resolve().parents[1]
p=argparse.ArgumentParser()
p.add_argument("csv",type=Path)
args=p.parse_args()
con=duckdb.connect()
sql=(ROOT/"src/hw3_salary_reference.sql").read_text().replace("@CSV@",str(args.csv.resolve()).replace("'","''"))
con.execute(sql)
print(json.dumps({"variant":con.execute("select count(*) from vac_all").fetchone()[0],
                  "salary_raw":con.execute("select count(*) from sal_raw").fetchone()[0],
                  "salary_clipped":con.execute("select count(*) from sal_clip").fetchone()[0],
                  "salary_deduplicated":con.execute("select count(*) from sal").fetchone()[0]}))
con.execute("CREATE TEMP TABLE hw3_skills AS SELECT skills.*, sal.net FROM skills LEFT JOIN sal USING(vacancy_id)")
for n in (1,2,3):
    aliases=", ".join(f"{name}.skill AS skill_{i}" for i,name in enumerate("abc"[:n],1))
    joins="".join(f" JOIN hw3_skills {name} ON a.vacancy_id={name}.vacancy_id AND {prev}.skill<{name}.skill" for prev,name in zip("ab","bc"[:n-1]))
    grouping=", ".join(str(i) for i in range(1,n+1))
    q=f"""SELECT {aliases}, count(*) AS vacancy_count, count(a.net) AS salary_count,
                 CASE WHEN count(a.net)>=30 THEN median(a.net) END AS median_salary
          FROM hw3_skills a {joins} GROUP BY {grouping}
          ORDER BY vacancy_count DESC,{grouping}"""
    cursor=con.execute(q)
    rows=cursor.fetchmany(10)
    columns=[d[0] for d in cursor.description]
    with (ROOT/"results"/f"hw3_top{n}.csv").open("w",newline="",encoding="utf-8") as out:
        writer=csv.writer(out); writer.writerow(columns); writer.writerows(rows)
    print(json.dumps({"size":n,"top10":rows},ensure_ascii=False))
