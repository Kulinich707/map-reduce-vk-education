import os
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
CATALOG = "lake"
GOLD = "lake.gold.skill_salary"
SILVER = "lake.silver.php_vacancies"


def python_catalog(lake):
    return SqlCatalog(CATALOG, uri=f"sqlite:///{lake / 'catalog.sqlite'}", warehouse=(lake / "warehouse").as_uri())


def start_spark(lake, jars, threads, memory):
    jars = sorted(jars.absolute().glob("*.jar"))
    if not any("iceberg-spark-runtime" in jar.name for jar in jars) or not any(
        "sqlite-jdbc" in jar.name for jar in jars
    ):
        raise FileNotFoundError("Загрузите JAR командой python src/bootstrap.py")
    warehouse = (lake / "warehouse").as_uri()
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")
    config = {
        "spark.jars": ",".join(str(jar) for jar in jars),
        "spark.driver.extraClassPath": os.pathsep.join(str(jar) for jar in jars),
        "spark.ui.showConsoleProgress": "false",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lake.type": "jdbc",
        "spark.sql.catalog.lake.uri": f"jdbc:sqlite:{lake / 'catalog.sqlite'}",
        "spark.sql.catalog.lake.warehouse": warehouse,
        "spark.sql.catalog.lake.cache-enabled": "false",
        "spark.driver.memory": memory,
        "spark.driver.host": "127.0.0.1",
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.ui.enabled": "false",
        "spark.sql.shuffle.partitions": str(max(12, threads * 8)),
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.ansi.enabled": "true",
    }
    builder = SparkSession.builder.appName("VK Education - PHP Iceberg").master(f"local[{threads}]")
    for key, value in config.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
