"""Import the original CSV with all fields as strings into Iceberg Bronze."""
import argparse
import csv
import json
import hashlib
from pathlib import Path
import os

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.fs as fs

from catalog_config import connect, export_config, ENDPOINT, BUCKET, RUNTIME

parser = argparse.ArgumentParser()
parser.add_argument("csv_path", type=Path)
args = parser.parse_args()
s3 = fs.S3FileSystem(access_key=os.environ["RUSTFS_ACCESS_KEY"],
                     secret_key=os.environ["RUSTFS_SECRET_KEY"], region="us-east-1",
                     endpoint_override=ENDPOINT, scheme="http", allow_bucket_creation=True)
if s3.get_file_info(BUCKET).type == fs.FileType.NotFound:
    s3.create_dir(BUCKET)
export_config()
catalog = connect()
for namespace in ("bronze", "silver", "gold"):
    if (namespace,) not in catalog.list_namespaces():
        catalog.create_namespace(namespace)
with args.csv_path.open(encoding="utf-8", newline="") as stream:
    columns = next(csv.reader(stream))
schema = pa.schema([(name, pa.string()) for name in columns])
table=catalog.create_table("bronze.vacancies", schema)
reader=pacsv.open_csv(str(args.csv_path), read_options=pacsv.ReadOptions(block_size=32*1024**2),
                      parse_options=pacsv.ParseOptions(newlines_in_values=True, double_quote=True),
                      convert_options=pacsv.ConvertOptions(column_types=schema, strings_can_be_null=False))
count=0
for i, batch in enumerate(reader,1):
    table.append(pa.Table.from_batches([batch], schema=schema))
    count += batch.num_rows
    print(f"batch={i} rows={batch.num_rows} total={count}", flush=True)
table=catalog.load_table("bronze.vacancies")
actual=table.scan().count()
assert count == actual
print(json.dumps({"table":"bronze.vacancies","rows":actual,"columns":columns,
                  "source_bytes":args.csv_path.stat().st_size,
                  "snapshot":table.current_snapshot().snapshot_id,
                  "location":table.location()},ensure_ascii=False),flush=True)
# Materialize only a local staging view for Spark; read exclusively from Iceberg.
import pyarrow.parquet as pq
stage=RUNTIME/"bronze-spark"
stage.mkdir(exist_ok=True)
for i,batch in enumerate(table.scan().to_arrow_batch_reader()):
    pq.write_table(pa.Table.from_batches([batch]),stage/f"part-{i:05}.parquet")
print("Spark staging from Iceberg complete",flush=True)
