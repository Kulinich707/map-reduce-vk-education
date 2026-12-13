import argparse
import csv
import hashlib
import json
import sys
import zipfile
from collections import Counter
from pathlib import Path

from warehouse import ROOT, SILVER, catalog


def read_descriptions(sources, csv_path, zip_path):
    zip_ids = {str(key) for key, source in sources.items() if source == "hh_zip"}
    csv_ids = {str(key) for key, source in sources.items() if source == "csv"}
    descriptions = {}
    with zipfile.ZipFile(zip_path) as archive:
        for member in archive.namelist():
            if member.endswith(".json") and Path(member).stem in zip_ids:
                row = json.loads(archive.read(member))
                if str(row["vacancy_id"]) != Path(member).stem:
                    raise ValueError(f"ID в записи и имени файла различаются: {member}")
                descriptions[int(row["vacancy_id"])] = row["description"] or ""
    remaining_ids = csv_ids.copy()
    csv.field_size_limit(sys.maxsize)
    with csv_path.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            key = row["vacancy_id"].strip()
            if key in remaining_ids:
                descriptions[int(key)] = row["description"]
                remaining_ids.remove(key)
            if not remaining_ids:
                break
    missing = sorted(sources.keys() - descriptions.keys())
    if missing:
        raise ValueError(f"Отсутствуют описания для {len(missing)} ID: {missing[:10]}")
    return descriptions


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", required=True, type=Path)
    parser.add_argument("--hh", required=True, type=Path)
    parser.add_argument("--count", default=150, type=int)
    parser.add_argument("--out", default=ROOT / "data", type=Path)
    args = parser.parse_args()
    if args.count < 150:
        parser.error("--count должен быть не меньше 150")
    table = catalog().load_table(SILVER)
    columns = ("vacancy_id", "title", "published_date", "source_file")
    silver = table.scan(selected_fields=columns).to_arrow().to_pylist()
    source_by_id = {row["vacancy_id"]: row["source_file"] for row in silver}
    if len(source_by_id) != len(silver):
        raise ValueError("Найдены повторные ID в Silver")
    descriptions = read_descriptions(source_by_id, args.csv, args.hh)
    ordered = sorted(silver, key=lambda row: (row["published_date"], row["vacancy_id"]), reverse=True)
    by_description = {}
    for row in ordered:
        description = descriptions[row["vacancy_id"]]
        by_description.setdefault(description, {
            "vacancy_id": row["vacancy_id"], "name": row["title"], "description": description,
            "published_date": row["published_date"].isoformat(),
        })
    batch = list(by_description.values())[:args.count]
    if len(batch) != args.count:
        raise ValueError(f"После дедупликации доступно только {len(batch)} вакансий")
    args.out.mkdir(parents=True, exist_ok=True)
    batch_path = args.out / "batch.jsonl"
    with batch_path.open("w", encoding="utf-8") as stream:
        for row in batch:
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")
    last_position = next(
        position for position, row in enumerate(ordered, start=1)
        if row["vacancy_id"] == batch[-1]["vacancy_id"]
    )
    summary = dict(
        silver_table=SILVER,
        silver_snapshot_id=table.current_snapshot().snapshot_id,
        silver_rows=len(silver),
        descriptions_joined=len(descriptions),
        unique_descriptions=len(by_description),
        duplicate_descriptions_dropped=len(silver) - len(by_description),
        duplicate_descriptions_before_cut=last_position - len(batch),
        selected=len(batch),
        selected_sources=dict(Counter(source_by_id[row["vacancy_id"]] for row in batch)),
        first={"id": batch[0]["vacancy_id"], "date": batch[0]["published_date"]},
        last={"id": batch[-1]["vacancy_id"], "date": batch[-1]["published_date"]},
        csv_sha256=sha256(args.csv), zip_sha256=sha256(args.hh), batch_sha256=sha256(batch_path),
    )
    (args.out / "selection.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
