import argparse
import csv
import hashlib
import json
from collections import Counter
from pathlib import Path

from broker import ROOT, load_batch
from warehouse import ANSWERS, FIELDS, catalog


def export(batch_path, output):
    expected = [row["vacancy_id"] for row in load_batch(batch_path)]
    table = catalog().load_table(ANSWERS)
    rows = table.scan().to_arrow().to_pylist()
    counts = Counter(row["vacancy_id"] for row in rows)
    expected_ids = set(expected)
    if len(expected) < 150 or len(expected_ids) != len(expected):
        raise ValueError("Некорректный список исходных ID")
    if tuple(field.name for field in table.schema().fields) != FIELDS:
        raise ValueError("Схема Iceberg не совпала с контрактом answers")
    by_id = {row["vacancy_id"]: row for row in rows}
    result = {
        "table": ANSWERS,
        "snapshot_id": table.current_snapshot().snapshot_id,
        "expected": len(expected),
        "actual": len(rows),
        "distinct_ids": len(counts),
        "missing_ids": sorted(expected_ids - counts.keys()),
        "unexpected_ids": sorted(counts.keys() - expected_ids),
        "duplicate_ids": sorted(key for key, count in counts.items() if count > 1),
        "grades": dict(Counter(row["grade"] for row in rows)),
        "work_formats": dict(Counter(row["work_format"] for row in rows)),
        "ok": len(expected) == len(rows) and all(count == 1 for count in counts.values()) and expected_ids == counts.keys(),
    }
    output.mkdir(parents=True, exist_ok=True)
    if result["ok"]:
        csv_path = output / "answers.csv"
        with csv_path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(by_id[key] for key in expected)
        with csv_path.open("rb") as stream:
            result["csv_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
    (output / "integrity.json").write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    if not result["ok"]:
        raise ValueError(result)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", default=ROOT / "data/batch.jsonl")
    parser.add_argument("--output", default=ROOT / "results", type=Path)
    args = parser.parse_args()
    print(json.dumps(export(args.batch, args.output), ensure_ascii=False, indent=2))
