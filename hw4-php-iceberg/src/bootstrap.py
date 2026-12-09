import hashlib
from pathlib import Path
from urllib.request import urlopen

MAVEN = "https://repo.maven.apache.org/maven2"
ARTIFACTS = {
    "iceberg-spark-runtime-3.5_2.12-1.9.1.jar": (
        "org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.1",
        "081a420a912e1f926890b2ceb345d3c234903f04e6a7f45b52615a1f708eb8da",
    ),
    "sqlite-jdbc-3.46.1.3.jar": (
        "org/xerial/sqlite-jdbc/3.46.1.3",
        "4a4832720a65eaf7f4d6fd7ede52087b994dc5633c076f9e994dc0c8b4b0b4fa",
    ),
}


if __name__ == "__main__":
    jars = Path(__file__).resolve().parents[1] / "jars"
    jars.mkdir(exist_ok=True)
    for name, (group, expected) in ARTIFACTS.items():
        target = jars / name
        if target.exists():
            with target.open("rb") as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() == expected:
                    continue
        with urlopen(f"{MAVEN}/{group}/{name}", timeout=90) as response:
            data = response.read()
        if hashlib.sha256(data).hexdigest() != expected:
            raise RuntimeError(f"Контрольная сумма JAR не совпала: {name}")
        target.write_bytes(data)
        print(target)
