import hashlib
from pathlib import Path

import pytest

from scripts import iceberg_jar


def test_runtime_install_and_offline_reuse(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ICEBERG_JAR", raising=False)
    monkeypatch.setattr(iceberg_jar, "SHA512", hashlib.sha512(b"jar").hexdigest())
    monkeypatch.setattr(
        iceberg_jar, "urlretrieve", lambda url, path: path.write_bytes(b"jar")
    )
    with pytest.raises(FileNotFoundError, match="make setup"):
        iceberg_jar.resolve(False)
    installed = iceberg_jar.resolve(True)
    assert installed.is_absolute()
    assert iceberg_jar.resolve(False) == installed


def test_reject_corrupt_runtime(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ICEBERG_JAR", raising=False)
    monkeypatch.setattr(
        iceberg_jar, "urlretrieve", lambda url, path: path.write_bytes(b"bad")
    )
    with pytest.raises(ValueError, match="checksum"):
        iceberg_jar.resolve(True)
    assert not iceberg_jar.LOCAL.exists()
    override = Path("override.jar")
    override.write_bytes(b"bad")
    monkeypatch.setenv("ICEBERG_JAR", str(override))
    with pytest.raises(ValueError, match="checksum"):
        iceberg_jar.resolve(False)
