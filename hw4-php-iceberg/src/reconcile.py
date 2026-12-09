import csv
import gzip
import json
import re
from collections import Counter, defaultdict
from statistics import median

from session import ROOT

ORDER = "vacancy_count DESC, stack ASC"


def hw3_singletons():
    salaries = defaultdict(list)
    with gzip.open(ROOT / "hw3/php_vacancies.csv.gz", "rt", encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            if row["currency"].upper() not in ("RUR", "RUB") or row["gross"] != "false":
                continue
            bounds = [float(row[key]) for key in ("salary_from", "salary_to") if row[key] and float(row[key]) > 0]
            if bounds:
                skills = {
                    re.sub(r"\s+", " ", skill.strip()).lower()
                    for skill in json.loads(row["skills_json"]) if skill.strip()
                }
                for skill in skills:
                    salaries[skill].append(sum(bounds) / len(bounds))
    return {(skill,): (len(values), median(values)) for skill, values in salaries.items() if len(values) >= 10}


def run_reconciliation(spark, gold, export):
    with gzip.open(ROOT / "hw3/baseline_30.json.gz", "rt", encoding="utf-8") as stream:
        freq = {tuple(json.loads(key)): n for key, n in json.load(stream).items()}
    singles = hw3_singletons()
    comparison = dict(singles)
    with (ROOT / "hw3/salary_grouped.csv").open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            stack = tuple(json.loads(row["combo"]))
            if freq[stack] != int(row["support"]):
                raise AssertionError(f"Разные частоты в исходных результатах ДЗ 3: {stack}")
            comparison[stack] = int(row["salary_n"]), float(row["median_with"])

    mismatch_freq = missing_salaries = mismatched_salaries = count = 0
    checked_salary = Counter()
    missing_keys = set(freq)
    for row in spark.sql("""
        SELECT k, stack, vacancy_count, hw3_salary_count, hw3_median FROM stack_aggregates
    """).toLocalIterator():
        key = tuple(row.stack)
        count += 1
        mismatch_freq += freq.get(key) != row.vacancy_count
        missing_keys.discard(key)
        if row.hw3_salary_count >= 10:
            checked_salary[row.k] += 1
            if key not in comparison:
                missing_salaries += 1
            else:
                expected = comparison.pop(key)
                mismatched_salaries += (row.hw3_salary_count, float(row.hw3_median)) != expected
    if mismatch_freq or missing_keys or missing_salaries or mismatched_salaries or comparison:
        raise AssertionError({
            "frequency_mismatches": mismatch_freq, "frequency_missing": len(missing_keys),
            "salary_missing_in_hw3": missing_salaries, "salary_missing_in_spark": len(comparison),
            "salary_mismatches": mismatched_salaries,
        })

    top = spark.sql(f"""
        WITH ranked AS (
          SELECT g.*, row_number() OVER (PARTITION BY k ORDER BY {ORDER}) AS rank
          FROM {gold} g
        )
        SELECT r.k, r.rank, r.stack, r.vacancy_count, a.hw3_salary_count,
               a.hw3_median, a.rub_with_gross_median, a.all_before_quality_median,
               r.salary_count, r.median_net_rub,
               r.median_net_rub - a.hw3_median AS median_delta_rub
        FROM ranked r JOIN stack_aggregates a ON r.stack = a.stack
        WHERE r.rank <= 10 ORDER BY r.k, r.rank
    """)
    export(top, "top10_hw3_reconciliation.csv")
    return {"frequency_keys_checked": count, "frequency_mismatches": mismatch_freq,
            "legacy_salary_groups_checked": dict(checked_salary), "legacy_salary_mismatches": mismatched_salaries}


def export_salary_rank(spark, relation, export, name):
    export(spark.sql(f"""
        SELECT k, rank, stack, vacancy_count, salary_count, median_net_rub
        FROM (
            SELECT *, row_number() OVER (
              PARTITION BY k ORDER BY median_net_rub DESC, salary_count DESC, stack ASC
            ) rank FROM {relation} WHERE median_net_rub IS NOT NULL
        ) r WHERE rank <= 10 ORDER BY k, rank
    """), name)
