"""Silver and Gold calculations in local PySpark, Iceberg persistence with PyIceberg."""
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq
import pyarrow.dataset as ds
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.transforms import MonthTransform
from pyspark.sql import SparkSession, Window, functions as F

from catalog_config import connect, ROOT, RUNTIME

RESULTS = ROOT / "results"
RESULTS.mkdir(exist_ok=True)
spark = (SparkSession.builder.appName("HW6 CSharp Lakehouse").master("local[4]")
         .config("spark.driver.memory", "3g")
         .config("spark.sql.shuffle.partitions", "12")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.driver.host", "127.0.0.1")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
catalog = connect()


def report(event, **data):
    print(json.dumps({"event": event, **data}, ensure_ascii=False, default=str), flush=True)


def normalized(col):
    return F.regexp_replace(F.lower(F.coalesce(col, F.lit(""))), "с#", "c#")


def materialize(frame, path):
    frame.write.mode("overwrite").parquet(str(path))
    return ds.dataset(str(path), format="parquet").to_table()


bronze = spark.read.parquet(str(RUNTIME / "bronze-spark"))
pattern = r"c#|c ?sharp|\.net([^a-z]|$)|dotnet"
variant = bronze.where((F.col("role") == "Программист, разработчик") &
                       (normalized(F.col("name")).rlike(pattern) |
                        normalized(F.col("key_skills")).rlike(pattern)))
variant = (variant.withColumn("vacancy_id_raw", F.col("vacancy_id"))
           .withColumn("vacancy_id", F.expr("try_cast(vacancy_id as bigint)"))
           .withColumn("employer_id", F.expr("try_cast(employer_id as bigint)"))
           .withColumn("published_at", F.expr("try_cast(published_at as date)"))
           .withColumn("snapshot_date", F.expr("try_cast(snapshot_date as date)"))
           .withColumn("salary_from", F.expr("try_cast(salary_from as double)"))
           .withColumn("salary_to", F.expr("try_cast(salary_to as double)"))
           .withColumn("gross", F.expr("try_cast(gross as boolean)"))
           .withColumn("skills", F.array_sort(F.array_distinct(F.filter(
               F.transform(F.split(normalized(F.col("key_skills")), ";"), lambda s: F.trim(s)),
               lambda s: s != "")))))
variant = variant.persist()
source_count = variant.count()

# Required identifiers and names: null IDs cannot be joined or streamed reliably.
required_bad = variant.where(F.col("vacancy_id").isNull() | (F.trim("name") == "")).count()
# Publication date must be present and cannot lie in the future.
date_bad = variant.where(F.col("published_at").isNull() |
                         (F.col("published_at") > F.current_date())).count()
# Duplicate identifiers would inflate stack frequencies and break the streaming batch.
duplicate_ids = source_count - variant.select("vacancy_id").distinct().count()
# Skills must be nonempty within the array, unique, trimmed and normalized.
skills_bad = variant.where((F.size("skills") != F.size(F.array_distinct("skills"))) |
    F.exists("skills", lambda s: (s == "") | (s != F.trim(s)) | (s != F.lower(s)))).count()
assert not (required_bad or date_bad or duplicate_ids or skills_bad)
# Net salaries are computed only for RUR as in HW3; missing/non-ruble salaries remain null.
mid = F.when(F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull(),
             (F.col("salary_from") + F.col("salary_to"))/2).otherwise(
             F.coalesce("salary_from", "salary_to"))
net = F.when(F.col("currency") == "RUR",
             mid * F.when(F.col("gross") == True, F.lit(0.87)).otherwise(F.lit(1.0)))
variant = variant.withColumn("salary_net_raw", net)
# Reject salary outliers for median only; retain vacancies for frequency and HW7.
outlier = variant.where(F.col("salary_net_raw").isNotNull() &
                        ~F.col("salary_net_raw").between(20000, 1000000)).count()
variant = variant.withColumn("salary_net", F.when(F.col("salary_net_raw").between(20000,1000000),
                                                   F.col("salary_net_raw")))
valid = variant.where(F.col("salary_net").isNotNull())
# Match HW3 salary deduplication: employer + lowercased title + identical net salary.
w = Window.partitionBy("employer_id", F.lower("name"), "salary_net").orderBy("vacancy_id_raw")
kept = (valid.withColumn("rn", F.row_number().over(w)).where(F.col("rn")==1)
        .select("vacancy_id").withColumn("salary_eligible", F.lit(True)))
variant = variant.join(kept, "vacancy_id", "left").fillna(False, subset=["salary_eligible"])
# Use the boolean directly; an ineligible salary is null while the vacancy stays in Silver.
variant = variant.withColumn("salary_for_median", F.when(F.col("salary_eligible"), F.col("salary_net")))
variant = variant.drop("vacancy_id_raw")
quality = dict(source_count=source_count, required_bad=required_bad, date_bad=date_bad,
               duplicate_ids=duplicate_ids, skills_bad=skills_bad, salary_outliers=outlier,
               salary_candidates=valid.count(), salary_eligible=kept.count(),
               no_skills=variant.where(F.size("skills")==0).count())
report("quality", **quality)
silver_data = materialize(variant, RUNTIME/"silver-spark")
silver_schema = catalog.create_table("silver.csharp_vacancies", silver_data.schema).schema()
silver=catalog.load_table("silver.csharp_vacancies")
field=silver_schema.find_field("published_at")
silver.update_spec().add_field(field.name, MonthTransform(), "published_month").commit()
silver.append(silver_data)
silver=catalog.load_table("silver.csharp_vacancies")
assert silver.scan().count() == source_count
report("silver", rows=source_count, location=silver.location(), snapshot=silver.current_snapshot().snapshot_id,
       partition=str(silver.spec()))
# Read the actual committed Iceberg Silver snapshot for Gold.
pq.write_table(silver.scan().to_arrow(), RUNTIME/"silver-for-gold.parquet")
silver_df=spark.read.parquet(str(RUNTIME/"silver-for-gold.parquet"))
skills = silver_df.select("vacancy_id","salary_for_median",F.explode("skills").alias("skill")).cache()
keys = ["stack_size","skill_1","skill_2","skill_3"]
single = skills.select(F.lit(1).alias("stack_size"),F.col("skill").alias("skill_1"),
                       F.lit("").alias("skill_2"),F.lit("").alias("skill_3"),"salary_for_median")
a=skills.alias("a")
b=skills.alias("b")
c=skills.alias("c")
pairs=a.join(b,(F.col("a.vacancy_id")==F.col("b.vacancy_id")) & (F.col("a.skill")<F.col("b.skill")))
pair=pairs.select(F.lit(2).alias("stack_size"),F.col("a.skill").alias("skill_1"),F.col("b.skill").alias("skill_2"),
                  F.lit("").alias("skill_3"),F.col("a.salary_for_median").alias("salary_for_median"))
triple=pairs.join(c,(F.col("a.vacancy_id")==F.col("c.vacancy_id")) & (F.col("b.skill")<F.col("c.skill"))).select(
    F.lit(3).alias("stack_size"),F.col("a.skill").alias("skill_1"),F.col("b.skill").alias("skill_2"),
    F.col("c.skill").alias("skill_3"),F.col("a.salary_for_median").alias("salary_for_median"))
aggregate=(single.unionByName(pair).unionByName(triple).groupBy(*keys).agg(
    F.count("*").alias("vacancy_count"), F.count("salary_for_median").alias("salary_count"),
    F.expr("percentile(salary_for_median, 0.5)").alias("exact_median"))).cache()
report("stacks", by_size=[r.asDict() for r in aggregate.groupBy("stack_size").agg(
    F.count("*").alias("unique"),F.sum("vacancy_count").alias("occurrences")).orderBy("stack_size").collect()])


def version(threshold):
    return aggregate.withColumn("median_salary",F.when(F.col("salary_count")>=threshold,F.col("exact_median"))).drop("exact_median")


v30=version(30)
v30_data=materialize(v30,RUNTIME/"gold30-spark")
gold=catalog.create_table("gold.skill_salary",v30_data.schema)
gold.append(v30_data)
gold=catalog.load_table("gold.skill_salary")
old=gold.current_snapshot().snapshot_id
gold.manage_snapshots().create_tag(old,"hw3").commit()
v10_data=materialize(version(10),RUNTIME/"gold10-spark")
gold=catalog.load_table("gold.skill_salary")
gold.overwrite(v10_data)
gold=catalog.load_table("gold.skill_salary")
tag=gold.refs()["hw3"].snapshot_id
assert tag==old
old_arrow=gold.scan(snapshot_id=tag).to_arrow()
new_arrow=gold.scan().to_arrow()
report("snapshots", history=[{"id":s.snapshot_id,"parent":s.parent_snapshot_id,"timestamp_ms":s.timestamp_ms,
                                  "operation":str(s.summary.operation)} for s in gold.snapshots()],
       tag=tag,current=gold.current_snapshot().snapshot_id, location=gold.location())
import pyarrow.csv as acsv
acsv.write_csv(old_arrow,str(RESULTS/"gold_hw3.csv"))
acsv.write_csv(new_arrow,str(RESULTS/"gold_current.csv"))
pq.write_table(old_arrow,RUNTIME/"old_gold.parquet")
pq.write_table(new_arrow,RUNTIME/"new_gold.parquet")
old_df=spark.read.parquet(str(RUNTIME/"old_gold.parquet"))
new_df=spark.read.parquet(str(RUNTIME/"new_gold.parquet"))
comparison=old_df.alias("o").join(new_df.alias("n"),keys)
report("version_comparison",by_size=[row.asDict() for row in comparison.groupBy("stack_size").agg(
    F.count("*").alias("stacks"),
    F.count("o.median_salary").alias("median_before"),
    F.count("n.median_salary").alias("median_after"),
    F.sum(F.when(F.col("o.median_salary").isNull() & F.col("n.median_salary").isNotNull(),1).otherwise(0)).alias("new_medians"),
    F.sum(F.when(F.col("o.vacancy_count")!=F.col("n.vacancy_count"),1).otherwise(0)).alias("changed_counts"),
    F.sum(F.when(F.col("o.median_salary").isNotNull() & (F.col("o.median_salary")!=F.col("n.median_salary")),1).otherwise(0)).alias("changed_existing_medians")
).orderBy("stack_size").collect()])
assert old_arrow.num_rows==new_arrow.num_rows
spark.stop()
