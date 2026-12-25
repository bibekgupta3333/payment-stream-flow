"""Resolve a verified local runtime for the Spark tests, downloading only at setup."""

import argparse
import hashlib
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlretrieve

ARTIFACT = "iceberg-spark-runtime-4.0_2.13"
VERSION = "1.10.1"
NAME = f"{ARTIFACT}-{VERSION}.jar"
URL = f"https://repo.maven.apache.org/maven2/org/apache/iceberg/{ARTIFACT}/{VERSION}/{NAME}"
SHA512 = (
    "69ab79b02537e9a865556ded766137ecca33613ef72b6f94659174135614dc09"
    "5556f3df187d54e1d66388e65557e0cc26ba3dab53ac0a3f7163cf7afc7e13e4"
)
LOCAL = Path(".local/jars") / NAME


def verify(path: Path) -> Path:
    with path.open("rb") as file:
        if hashlib.file_digest(file, "sha512").hexdigest() != SHA512:
            raise ValueError(f"Iceberg checksum mismatch for {path}")
    return path.resolve()


def resolve(install: bool) -> Path:
    if override := os.getenv("ICEBERG_JAR"):
        return verify(Path(override))
    if LOCAL.is_file():
        return verify(LOCAL)
    if not install:
        raise FileNotFoundError("Iceberg runtime missing. Run make setup first.")
    LOCAL.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=LOCAL.parent) as directory:
        download = Path(directory) / NAME
        urlretrieve(URL, download)
        verify(download).replace(LOCAL)
    return LOCAL.resolve()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--install", action="store_true")
    try:
        print(resolve(parser.parse_args().install))
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")
