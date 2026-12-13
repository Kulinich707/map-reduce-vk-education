import argparse
import os
import zipfile
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

ROOT = Path(__file__).resolve().parents[1]
ANCHOR = Path("/tmp/vk-hw4-php-iceberg-7249")
SILVER = "silver.php_vacancies"
ANSWERS = "streaming.answers"
FIELDS = ("vacancy_id", "grade", "work_format", "model", "answered_at")
ANSWER_SCHEMA = Schema(
    *(
        NestedField(i, field, LongType() if i == 1 else StringType(), required=True)
        for i, field in enumerate(FIELDS, start=1)
    )
)
ARROW_SCHEMA = pa.schema(
    [pa.field(field, pa.int64() if field == "vacancy_id" else pa.string(), nullable=False) for field in FIELDS]
)


def catalog():
    if not (ANCHOR / "catalog.sqlite").is_file():
        raise FileNotFoundError(f"Нет каталога Iceberg по пути {ANCHOR}. Запустите warehouse.py.")
    return SqlCatalog(
        "lake",
        uri=f"sqlite:///{ANCHOR / 'catalog.sqlite'}",
        warehouse=(ANCHOR / "warehouse").as_uri(),
    )


def attach(archive, directory):
    directory = directory.resolve()
    lake = directory / "lake"
    if os.path.lexists(ANCHOR) and ANCHOR.resolve() != lake:
        raise RuntimeError(f"{ANCHOR} уже указывает на другой каталог")
    if not lake.exists():
        directory.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(archive) as bundle:
            entries = [name for name in bundle.namelist() if name.startswith("lake/")]
            if "lake/catalog.sqlite" not in entries:
                raise ValueError("В архиве отсутствует lake/catalog.sqlite")
            bundle.extractall(directory, members=entries)
    if not os.path.lexists(ANCHOR):
        ANCHOR.symlink_to(lake, target_is_directory=True)
    print(f"{ANCHOR} -> {lake}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive", type=Path, default=ROOT / "reference/silver-catalog.zip")
    parser.add_argument("--directory", type=Path, default=ROOT / ".local")
    args = parser.parse_args()
    attach(args.archive, args.directory)
