import argparse
import csv
import gzip
import json
import re
from collections import defaultdict
from decimal import ROUND_HALF_UP, Decimal
from itertools import combinations
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
CURRENCY = {"RUR": "RUB", "BYR": "BYN"}


def salaries_by_stack():
    with (ROOT / "reference/cbr_daily.csv").open(encoding="utf-8", newline="") as stream:
        fx = {(r["currency"], r["calendar_date"]): Decimal(r["value_rub"]) / int(r["nominal"])
              for r in csv.DictReader(stream)}
    salaries = defaultdict(list)
    with gzip.open(ROOT / "hw3/php_vacancies.csv.gz", "rt", encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            bounds = [Decimal(row[col]) for col in ("salary_from", "salary_to") if row[col]]
            if not bounds:
                continue
            assert all(value > 0 for value in bounds) and bounds == sorted(bounds)
            salary = sum(bounds) / len(bounds)
            currency = CURRENCY.get(row["currency"], row["currency"])
            if currency != "RUB":
                rate = fx[currency, row["published_at"]].quantize(Decimal("0.0000000001"), rounding=ROUND_HALF_UP)
                salary = (salary * rate).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)
            if row["gross"] == "true":
                tax = salary * Decimal("0.13") + max(salary * 12 - 5_000_000, 0) * Decimal("0.02") / 12
                salary -= tax
            else:
                assert row["gross"] == "false"
            salary = salary.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            if not 10_000 <= salary <= 2_000_000:
                continue
            skills = sorted({
                re.sub(r"\s+", " ", s.strip()).lower()
                for s in json.loads(row["skills_json"]) if s.strip()
            })
            for k in (1, 2, 3):
                for stack in combinations(skills, k):
                    salaries[stack].append(salary)
    return salaries


def verify(directory):
    salaries = salaries_by_stack()
    expected = {key: (len(values), median(values)) for key, values in salaries.items() if 10 <= len(values) < 30}
    with (directory / "new_medians.csv").open(encoding="utf-8", newline="") as stream:
        actual = {tuple(json.loads(r["stack"])): (int(r["salary_count"]), Decimal(r["median_net_rub"]))
                  for r in csv.DictReader(stream)}
    if expected != actual:
        changes = sorted(k for k in actual.keys() | expected.keys() if actual.get(k) != expected.get(k))
        raise AssertionError(f"Расхождения у {len(changes)} стеков, примеры {changes[:5]}")
    with (directory / "version_summary.csv").open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            support = [len(values) for stack, values in salaries.items() if len(stack) == int(row["k"])]
            assert sum(n >= 30 for n in support) == int(row["medians_30"])
            assert sum(n >= 10 for n in support) == int(row["medians_10"])
    print(json.dumps({"independent_new_medians_checked": len(actual), "mismatches": 0}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=ROOT / "results")
    verify(parser.parse_args().results)
