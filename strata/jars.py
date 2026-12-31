"""Installe le connecteur Kafka correspondant à Spark 4.0.1 / Scala 2.13."""

import shutil
from pathlib import Path
from urllib.request import urlopen

import pyspark

if __name__ == "__main__":
    dest = Path(pyspark.__file__).parent / "jars"
    for group, artifact, version in [
        ("spark", "spark-sql-kafka-0-10_2.13", "4.0.1"),
        ("spark", "spark-token-provider-kafka-0-10_2.13", "4.0.1"),
        ("kafka", "kafka-clients", "3.9.1"),
        ("commons", "commons-pool2", "2.12.0"),
    ]:
        name = f"{artifact}-{version}.jar"
        uri = f"https://repo.maven.apache.org/maven2/org/apache/{group}/{artifact}/{version}/{name}"
        with urlopen(uri, timeout=90) as r, (dest / name).open("wb") as out:
            shutil.copyfileobj(r, out)
