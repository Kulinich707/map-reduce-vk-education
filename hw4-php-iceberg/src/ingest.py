import csv
import hashlib
import json
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROLE = "Программист, разработчик"
CHUNK = 4096


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def csv_to_parquet(source: Path, target: Path):
    csv.field_size_limit(10_000_000)
    with source.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.reader(stream, strict=True)
        fields = next(rows)
        if len(fields) != len(set(fields)) or "_source_row" in fields:
            raise ValueError("Повторяющиеся или зарезервированные поля CSV")
        schema = pa.schema([(key, pa.string()) for key in [*fields, "_source_row"]])
        count = multiline = 0
        block = []
        with pq.ParquetWriter(target, schema, compression="snappy") as writer:
            for count, values in enumerate(rows, 1):
                if len(values) != len(fields):
                    raise ValueError(f"CSV: неверное число полей в записи {count}")
                multiline += sum("\n" in value or "\r" in value for value in values)
                block.append(dict(zip(schema.names, [*values, str(count)])))
                if len(block) == CHUNK:
                    writer.write_table(pa.Table.from_pylist(block, schema=schema))
                    block.clear()
            if block:
                writer.write_table(pa.Table.from_pylist(block, schema=schema))
    return fields, count, multiline


def as_text(value):
    return "" if value is None else str(value)


def archive_to_parquet(source: Path, target: Path):
    fields = (
        "_source_row vacancy_id name role area salary_from salary_to currency gross "
        "skills_json published_at employer_id experience description"
    ).split()
    schema = pa.schema([(key, pa.string()) for key in fields])
    with zipfile.ZipFile(source) as archive:
        members = sorted(
            (item for item in archive.infolist() if not item.is_dir() and item.filename.endswith(".json")),
            key=lambda item: item.filename,
        )
        if len(members) > 100_000 or sum(item.file_size for item in members) > 2_000_000_000:
            raise ValueError("Архив выходит за допустимые размеры")
        block = []
        with pq.ParquetWriter(target, schema, compression="snappy") as writer:
            for number, member in enumerate(members, 1):
                raw = json.loads(archive.read(member))
                salary = raw.get("salary") or {}
                skills = [s["name"] if isinstance(s, dict) else s for s in raw.get("key_skills") or []]
                roles = [r.get("name", "") for r in raw.get("professional_roles") or []]
                published = raw.get("published_at")
                if isinstance(published, (int, float)):
                    published = datetime.fromtimestamp(published / 1000, timezone.utc).isoformat()
                row = (
                    number, raw["vacancy_id"], raw.get("name"), ROLE if ROLE in roles else "; ".join(roles),
                    (raw.get("area") or {}).get("name"), salary.get("from"), salary.get("to"),
                    salary.get("currency"), as_text(salary.get("gross")).lower(), json.dumps(skills, ensure_ascii=False),
                    published, raw.get("employer_id"), (raw.get("experience") or {}).get("name"), raw.get("description"),
                )
                block.append(dict(zip(fields, map(as_text, row))))
                if len(block) == CHUNK:
                    writer.write_table(pa.Table.from_pylist(block, schema=schema))
                    block.clear()
            if block:
                writer.write_table(pa.Table.from_pylist(block, schema=schema))
    return len(members)
