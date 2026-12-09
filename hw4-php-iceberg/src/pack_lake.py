import argparse
import sqlite3
import tempfile
import zipfile
from pathlib import Path
from urllib.parse import unquote, urlparse

ARCHIVE_ROOT = Path("/tmp/vk-hw4-php-iceberg-7249")
README = """# Архив таблиц Iceberg

Каталог SQLite и два слоя — Silver и Gold. В Gold сохранены текущий снапшот
с порогом 10 и снапшот с тегом hw3 и порогом 30.

После установки зависимостей проекта и JAR запустите из папки проекта:

    python src/inspect_lake.py --archive "/путь/к/этой/папке/lake"

Скрипт создаст локальную ссылку /tmp/vk-hw4-php-iceberg-7249 на папку lake.
Она нужна из-за абсолютных путей в манифестах. Поддерживаются macOS и Linux.
"""


def package(lake, output):
    if lake.absolute() != ARCHIVE_ROOT:
        raise ValueError(f"Для переносимого архива запустите расчёт с --lake {ARCHIVE_ROOT}")
    with tempfile.TemporaryDirectory(prefix="sql-copy-") as folder:
        temp_db = Path(folder) / "catalog.sqlite"
        with sqlite3.connect(f"{(lake / 'catalog.sqlite').as_uri()}?mode=ro", uri=True) as source:
            with sqlite3.connect(temp_db) as target:
                source.backup(target)
                target.execute("DELETE FROM iceberg_tables WHERE table_namespace NOT IN ('silver', 'gold')")
                target.execute("DELETE FROM iceberg_namespace_properties WHERE namespace NOT IN ('silver', 'gold')")
                target.commit()
                assert target.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
                locations = target.execute("SELECT metadata_location FROM iceberg_tables ORDER BY table_namespace").fetchall()
                assert len(locations) == 2
                table_folders = [Path(unquote(urlparse(location).path)).parent.parent for (location,) in locations]
                assert all(lake / "warehouse" in folder.parents and folder.is_dir() for folder in table_folders)
        with zipfile.ZipFile(output, mode="x", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as bundle:
            bundle.writestr("README.md", README)
            bundle.write(temp_db, "lake/catalog.sqlite")
            for folder in table_folders:
                for path in sorted(folder.rglob("*")):
                    if path.is_file() and not path.name.startswith("."):
                        bundle.write(path, Path("lake") / path.relative_to(lake))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", type=Path, default=ARCHIVE_ROOT)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    package(args.lake, args.archive)
