import argparse
import csv
import json
import tempfile
from datetime import date
from pathlib import Path

from pyspark import StorageLevel

from ingest import archive_to_parquet, csv_to_parquet, digest
from reconcile import export_salary_rank, run_reconciliation
from session import GOLD, ROOT, SILVER, python_catalog, start_spark

PROPS = "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')"


def log(message):
    print(message, flush=True)


def file_metadata(spark, table):
    return spark.sql(f"""
        SELECT file_format, count(*) file_count, sum(record_count) row_count,
               sum(file_size_in_bytes) bytes
        FROM {table}.files GROUP BY file_format
    """).collect()


def bronze(spark, args):
    for namespace in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE NAMESPACE lake.{namespace}")
    with tempfile.TemporaryDirectory(prefix="ingest-", dir=args.lake) as stage_dir:
        stage = Path(stage_dir)
        fields, n_csv, multiline = csv_to_parquet(args.csv, stage / "csv.parquet")
        n_zip = archive_to_parquet(args.hh_zip, stage / "json.parquet")
        for name, file, expected in (("it_vacancies_raw", "csv", n_csv), ("hh_archive", "json", n_zip)):
            spark.read.parquet(str(stage / f"{file}.parquet")).createOrReplaceTempView("bronze_stage")
            table = f"lake.bronze.{name}"
            spark.sql(f"CREATE TABLE {table} USING iceberg {PROPS} AS SELECT * FROM bronze_stage")
            assert {kind for _, kind in spark.table(table).dtypes} == {"string"}
            assert spark.table(table).count() == expected
            assert {row.file_format for row in file_metadata(spark, table)} == {"PARQUET"}
        assert spark.table("lake.bronze.it_vacancies_raw").columns == [*fields, "_source_row"]

    sources = spark.sql("""
        WITH input AS (
          SELECT vacancy_id FROM lake.bronze.it_vacancies_raw
          UNION ALL SELECT vacancy_id FROM lake.bronze.hh_archive
        )
        SELECT count(*) AS rows_total, count(DISTINCT nullif(trim(vacancy_id), '')) AS unique_ids,
               count(*) - count(DISTINCT nullif(trim(vacancy_id), '')) AS extra_rows
        FROM input
    """).first().asDict()
    sources.update({
        "csv_rows": n_csv, "zip_rows": n_zip, "csv_fields": fields,
        "csv_multiline_fields": multiline,
        "inputs": {path.name: {"sha256": digest(path), "bytes": path.stat().st_size}
                   for path in (args.csv, args.hh_zip, args.fx)},
    })
    log(f"Bronze: {n_csv} CSV + {n_zip} ZIP, {sources['unique_ids']} distinct IDs")
    return sources


def silver(spark, args, export):
    spark.read.option("header", "true").schema(
        "currency STRING, calendar_date DATE, rate_date DATE, nominal INT, value_rub DECIMAL(14,6)"
    ).csv(str(args.fx)).selectExpr("currency", "calendar_date", "rate_date",
                                  "cast(value_rub / nominal AS DECIMAL(18,10)) rate_rub").createOrReplaceTempView("fx_cbr")
    assert spark.sql("""
        SELECT count(*) FROM (
          SELECT currency, calendar_date FROM fx_cbr GROUP BY currency, calendar_date
          HAVING count(*) <> 1 OR min(rate_date) > calendar_date OR min(rate_rub) IS NULL OR min(rate_rub) <= 0
        )
    """).first()[0] == 0
    query = (ROOT / "sql/silver.sql").read_text().replace("{{AS_OF}}", args.as_of.isoformat())
    staged = spark.sql(query).persist(StorageLevel.MEMORY_AND_DISK)
    staged.createOrReplaceTempView("silver_quality")
    quality = spark.sql("""
        SELECT count(*) candidates,
               count_if(bad_required) bad_required, count_if(bad_date) bad_date,
               count_if(bad_skills) bad_skills, count_if(bad_bounds) bad_bounds,
               count_if(reversed_bounds) reversed_bounds, count_if(bad_salary_status) bad_salary_status,
               count_if(bad_range) bad_range,
               count_if(positive_mid IS NULL) without_positive_bounds,
               count_if(raw_from IS NULL OR trim(raw_from) = '' OR raw_to IS NULL OR trim(raw_to) = '') missing_at_least_one_bound,
               count_if(cardinality(skills) = 0) empty_stacks,
               count_if(cardinality(filter(skill_tokens, s -> s IS NOT NULL AND s <> '')) > cardinality(skills))
                  vacancies_with_repeated_skills,
               count_if(bad_required OR bad_date OR bad_skills) dropped_vacancies
        FROM silver_quality
    """).first().asDict()
    export(spark.sql("""
        SELECT vacancy_id, source_file, published_date, currency_original, gross,
               raw_from, raw_to, modeled_net_rub, bad_required, bad_date, bad_skills, bad_bounds,
               reversed_bounds, bad_salary_status, bad_range
        FROM silver_quality
        WHERE bad_required OR bad_date OR bad_skills OR bad_bounds OR reversed_bounds
              OR bad_salary_status OR bad_range
        ORDER BY vacancy_id, source_file, source_row
    """), "quality_anomalies.csv")
    spark.sql(f"""
        CREATE TABLE {SILVER} USING iceberg PARTITIONED BY (months(published_date)) {PROPS} AS
        SELECT vacancy_id, source_file, source_row, title, role, area, employer_id, experience,
               published_date, published_month, skills, currency_original, currency, gross,
               salary_from_original, salary_to_original, fx_rate_date, fx_rate, salary_rub,
               salary_hw3_rub, modeled_net_rub,
               CASE WHEN NOT (bad_bounds OR reversed_bounds OR bad_salary_status OR bad_range)
                 THEN cast(modeled_net_rub AS DECIMAL(18,2)) END salary_net_rub
        FROM silver_quality
        WHERE NOT (bad_required OR bad_date OR bad_skills)
    """)
    staged.unpersist()
    summary = spark.sql(f"""
        SELECT count(*) rows, count(DISTINCT vacancy_id) unique_ids,
               count_if(source_file = 'hh_zip') from_zip, count_if(source_file = 'csv') from_csv,
               min(published_date) min_date, max(published_date) max_date,
               max(size(skills)) max_skills, count(DISTINCT published_month) months,
               count(salary_hw3_rub) legacy_salary_count, median(salary_hw3_rub) legacy_median,
               count_if(currency = 'RUB' AND gross AND salary_net_rub IS NOT NULL) new_gross_rub,
               count_if(currency <> 'RUB' AND salary_net_rub IS NOT NULL) new_fx,
               count(salary_net_rub) clean_salary_count, median(salary_net_rub) clean_median
        FROM {SILVER}
    """).first().asDict()
    assert summary["rows"] == summary["unique_ids"] == quality["candidates"] - quality["dropped_vacancies"]
    export(spark.sql(f"""
        SELECT published_month, count(*) vacancy_count, count(salary_net_rub) salary_count
        FROM {SILVER} GROUP BY published_month ORDER BY published_month
    """), "silver_months.csv")
    export(spark.sql(f"""
        SELECT currency, gross, count(*) vacancy_count, count(salary_net_rub) salary_count,
               median(salary_net_rub) median_net_rub
        FROM {SILVER}
        WHERE currency IS NOT NULL AND currency <> ''
        GROUP BY currency,gross ORDER BY currency,gross
    """), "silver_currency.csv")
    partitions = spark.sql(f"""
        SELECT cast(partition.published_date_month AS STRING) AS iceberg_month,
               record_count, file_count
        FROM {SILVER}.partitions ORDER BY partition
    """)
    assert partitions.count() == summary["months"]
    export(partitions, "silver_partitions.csv")
    log(f"Silver: {summary['rows']} PHP rows, {summary['clean_salary_count']} clean salaries")
    return summary, quality


def projection(threshold):
    return f"""
        SELECT k, stack, vacancy_count, salary_count, {threshold} AS min_salary_count,
               CASE WHEN salary_count >= {threshold} THEN median_clean END AS median_net_rub
        FROM stack_aggregates
    """


def gold(spark, export):
    aggregates = spark.sql((ROOT / "sql/stacks.sql").read_text()).persist(StorageLevel.MEMORY_AND_DISK)
    aggregates.createOrReplaceTempView("stack_aggregates")
    spark.sql(f"CREATE TABLE {GOLD} USING iceberg {PROPS} AS {projection(30)}")
    spark.sql(f"ALTER TABLE {GOLD} CREATE TAG hw3")
    reconciliation = run_reconciliation(spark, GOLD, export)
    spark.sql(f"INSERT OVERWRITE TABLE {GOLD} {projection(10)}")
    old = f"(SELECT * FROM {GOLD} VERSION AS OF 'hw3')"
    export_salary_rank(spark, old, export, "top10_by_median_30.csv")
    export_salary_rank(spark, GOLD, export, "top10_by_median_10.csv")
    comparison = spark.sql(f"""
        SELECT coalesce(o.k, n.k) AS k, count(*) AS stacks,
               sum(n.vacancy_count) AS memberships,
               count(o.median_net_rub) AS medians_30, count(n.median_net_rub) AS medians_10,
               count_if(o.median_net_rub IS NULL AND n.median_net_rub IS NOT NULL) AS added_medians,
               count_if(o.median_net_rub IS NOT NULL AND NOT (o.median_net_rub <=> n.median_net_rub)) AS changed_old_medians,
               count_if(o.k IS NULL OR n.k IS NULL OR o.vacancy_count <> n.vacancy_count
                        OR o.salary_count <> n.salary_count) AS changed_counts,
               count_if(o.min_salary_count <> 30 OR n.min_salary_count <> 10
                        OR (n.median_net_rub IS NOT NULL) <> (n.salary_count >= 10)
                        OR (o.median_net_rub IS NOT NULL) <> (o.salary_count >= 30)) AS invalid_threshold
        FROM {old} o FULL OUTER JOIN {GOLD} n ON o.stack = n.stack
        GROUP BY coalesce(o.k, n.k) ORDER BY k
    """)
    versions = [row.asDict() for row in comparison.collect()]
    assert all(row["changed_old_medians"] == row["changed_counts"] == row["invalid_threshold"] == 0
               and row["medians_10"] - row["medians_30"] == row["added_medians"] for row in versions)
    export(comparison, "version_summary.csv")
    export(spark.sql(f"""
        SELECT n.k, n.stack, n.vacancy_count, n.salary_count, n.median_net_rub
        FROM {old} o JOIN {GOLD} n ON o.stack = n.stack
        WHERE o.median_net_rub IS NULL AND n.median_net_rub IS NOT NULL
        ORDER BY n.k, n.salary_count DESC, n.stack
    """), "new_medians.csv")
    for relation, cols, order in [
        ("history", "cast(made_current_at AS STRING) AS made_current_at, snapshot_id, parent_id, is_current_ancestor", "made_current_at"),
        ("snapshots", "cast(committed_at AS STRING) AS committed_at, snapshot_id, parent_id, operation", "committed_at"),
        ("refs", "name, type, snapshot_id", "name"),
    ]:
        export(spark.sql(f"SELECT {cols} FROM {GOLD}.{relation} ORDER BY {order}"), f"{relation}.csv")
    aggregates.unpersist()
    log("Gold: two snapshots and complete stack comparison")
    return versions, reconciliation


def inspect_python(lake, summary):
    catalog = python_catalog(lake)
    silver = catalog.load_table("silver.php_vacancies")
    gold = catalog.load_table("gold.skill_salary")
    old = gold.snapshot_by_name("hw3")
    tip = gold.current_snapshot()
    py_counts = {
        "silver": silver.scan().count(),
        "gold_hw3": gold.scan(snapshot_id=old.snapshot_id).count(),
        "gold_current": gold.scan().count(),
    }
    assert py_counts["silver"] == summary["silver"]["rows"]
    assert py_counts["gold_hw3"] == py_counts["gold_current"] == sum(r["stacks"] for r in summary["versions"])
    assert len(gold.snapshots()) == 2 and tip.parent_snapshot_id == old.snapshot_id
    assert [str(field.transform) for field in silver.spec().fields] == ["month"]
    return {"read_counts": py_counts, "tables": {
        name: [f"{ns}.{t}" for ns, t in catalog.list_tables(name)] for (name,) in catalog.list_namespaces()
    }, "snapshot_hw3": old.snapshot_id, "snapshot_current": tip.snapshot_id, "silver_partition": str(silver.spec())}


def output_writer(output):
    def export(df, filename):
        with (output / filename).open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(df.columns)
            for row in df.toLocalIterator():
                writer.writerow([json.dumps(v, ensure_ascii=False, separators=(",", ":")) if isinstance(v, list)
                                 else v for v in row])
    return export


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--hh-zip", type=Path, required=True)
    parser.add_argument("--fx", type=Path, default=ROOT / "reference/cbr_daily.csv")
    parser.add_argument("--lake", type=Path, default=ROOT / "local-lake")
    parser.add_argument("--out", type=Path, default=ROOT / "results")
    parser.add_argument("--jars", type=Path, default=ROOT / "jars")
    parser.add_argument("--as-of", type=date.fromisoformat, default=date(2026, 12, 8))
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory", default="4g")
    args = parser.parse_args()
    if args.threads < 1:
        parser.error("--threads must be positive")
    args.lake = args.lake.absolute()  # сохраняем имя символьной ссылки при переносе Iceberg
    for folder in (args.lake, args.out):
        folder.mkdir(parents=True, exist_ok=True)
        if any(folder.iterdir()):
            parser.error(f"Укажите пустой каталог: {folder}")
    spark = start_spark(args.lake, args.jars, args.threads, args.memory)
    export = output_writer(args.out)
    try:
        summary = {"spark_version": spark.version, "as_of": args.as_of.isoformat(),
                   "bronze": bronze(spark, args)}
        summary["silver"], summary["quality"] = silver(spark, args, export)
        summary["versions"], summary["reconciliation"] = gold(spark, export)
        summary["files"] = {
            t: [row.asDict() for row in file_metadata(spark, t)]
            for t in ("lake.bronze.it_vacancies_raw", "lake.bronze.hh_archive", SILVER, GOLD)
        }
        summary["pyiceberg"] = inspect_python(args.lake, summary)
        (args.out / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, default=str, indent=2) + "\n", encoding="utf-8"
        )
        log("PyIceberg: catalog, partition spec and both Gold snapshots verified")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
