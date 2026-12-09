import argparse
import json
import sqlite3
from pathlib import Path
from urllib.parse import unquote, urlparse

from session import GOLD, ROOT, SILVER, python_catalog, start_spark


def attach_archive(extracted):
    extracted = extracted.resolve(strict=True)
    with sqlite3.connect(f"{(extracted / 'catalog.sqlite').as_uri()}?mode=ro", uri=True) as db:
        locations = db.execute("SELECT metadata_location FROM iceberg_tables").fetchall()
    if not locations:
        raise ValueError("Пустой SQLite-каталог")
    roots = set()
    for (location,) in locations:
        url = urlparse(location)
        path = Path(unquote(url.path))
        if url.scheme not in ("", "file") or url.netloc or path.parent.name != "metadata":
            raise ValueError(f"Неожиданный адрес Iceberg: {location}")
        name_index = path.parts.index("warehouse")
        roots.add(Path(*path.parts[:name_index]))
    if len(roots) != 1:
        raise ValueError("Таблицы используют разные корни")
    root = roots.pop()
    if root == extracted:
        return root
    # Разрешаем создать только известную локальную ссылку для архива этой работы.
    if root != Path("/tmp/vk-hw4-php-iceberg-7249"):
        raise ValueError(f"Неизвестный корень архива: {root}")
    if root.is_symlink() and root.resolve() == extracted:
        return root
    if root.exists() or root.is_symlink():
        raise FileExistsError(f"{root} уже занят. Освободите этот путь перед подключением архива.")
    root.symlink_to(extracted, target_is_directory=True)
    return root


def run_queries(lake, jars):
    catalog = python_catalog(lake)
    gold = catalog.load_table("gold.skill_salary")
    tag = gold.snapshot_by_name("hw3")
    current = gold.current_snapshot()
    print(f"PyIceberg hw3={tag.snapshot_id} current={current.snapshot_id}")
    print(f"Строки Gold (hw3 / текущая): {gold.scan(snapshot_id=tag.snapshot_id).count()} / {gold.scan().count()}")
    for label, snapshot in (("hw3", tag), ("main", current)):
        singles = gold.scan(snapshot_id=snapshot.snapshot_id, row_filter="k = 1",
                            selected_fields=("median_net_rub",)).to_arrow()
        print(f"PyIceberg {label}: {len(singles)} одиночных навыков, "
              f"{len(singles) - singles['median_net_rub'].null_count} опубликованных медиан")
    spark = start_spark(lake, jars, 2, "2g")
    try:
        sql_lines = [
            line for line in (ROOT / "sql/inspect.sql").read_text().splitlines()
            if not line.lstrip().startswith("--")
        ]
        for statement in "\n".join(sql_lines).split(";"):
            if statement.strip():
                print(statement.strip() + ";", flush=True)
                spark.sql(statement.strip()).show(100, truncate=False)
        counts = {
            "silver": spark.table(SILVER).count(),
            "old": spark.sql(f"SELECT count(*) FROM {GOLD} VERSION AS OF 'hw3'").first()[0],
            "current": spark.table(GOLD).count(),
        }
        print(json.dumps(counts, ensure_ascii=False), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--archive", type=Path, help="Папка lake из распакованного архива")
    modes.add_argument("--lake", type=Path, help="Хранилище, созданное запуском run.py")
    parser.add_argument("--jars", type=Path, default=ROOT / "jars")
    args = parser.parse_args()
    run_queries(attach_archive(args.archive) if args.archive else args.lake.absolute(), args.jars)
