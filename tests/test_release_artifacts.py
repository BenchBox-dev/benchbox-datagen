import importlib.util
import io
from pathlib import Path
import tarfile
import zipfile

import pytest


spec = importlib.util.spec_from_file_location(
    "release_artifacts", Path(__file__).resolve().parent.parent / "tools/validate_release_artifacts.py"
)
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)


def artifacts(tmp_path):
    root = tmp_path / "artifacts"
    root.mkdir()
    notice = tmp_path / "THIRD_PARTY_LICENSES"
    notice.write_bytes(b"TPC notice\n")
    metadata = b"Name: benchbox-datagen\nVersion: 0.1.0\n\n"
    for name in release.WHEELS:
        directory = root / name
        directory.mkdir()
        with zipfile.ZipFile(directory / f"benchbox_datagen-0.1.0-{name}.whl", "w") as archive:
            archive.writestr("benchbox_datagen-0.1.0.dist-info/METADATA", metadata)
            archive.writestr("benchbox_datagen-0.1.0.dist-info/licenses/THIRD_PARTY_LICENSES", notice.read_bytes())
    directory = root / "sdist"
    directory.mkdir()
    with tarfile.open(directory / "benchbox_datagen-0.1.0.tar.gz", "w:gz") as archive:
        for name, data in (("PKG-INFO", metadata), ("THIRD_PARTY_LICENSES", notice.read_bytes())):
            info = tarfile.TarInfo("benchbox_datagen-0.1.0/" + name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    return root, notice


def test_valid_distributions_are_staged(tmp_path):
    root, notice = artifacts(tmp_path)
    stage = tmp_path / "stage"
    release.validate(root, "v0.1.0", notice, stage)
    assert len(list(stage.iterdir())) == 9


def test_wrong_tag_is_rejected(tmp_path):
    root, notice = artifacts(tmp_path)
    with pytest.raises(ValueError):
        release.validate(root, "v0.1.1", notice, tmp_path / "stage")


def test_missing_artifact_is_rejected(tmp_path):
    root, notice = artifacts(tmp_path)
    (root / "sdist" / "benchbox_datagen-0.1.0.tar.gz").unlink()
    with pytest.raises(ValueError):
        release.validate(root, "v0.1.0", notice, tmp_path / "stage")


def test_changed_notice_is_rejected(tmp_path):
    root, notice = artifacts(tmp_path)
    notice.write_bytes(b"different notice")
    with pytest.raises(ValueError):
        release.validate(root, "v0.1.0", notice, tmp_path / "stage")


def test_crlf_wheel_notice_is_accepted_and_staged_unchanged(tmp_path):
    root, notice = artifacts(tmp_path)
    wheel = next((root / "wheel-windows-x86_64").iterdir())
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("benchbox_datagen-0.1.0.dist-info/METADATA", b"Name: benchbox-datagen\nVersion: 0.1.0\n\n")
        archive.writestr("benchbox_datagen-0.1.0.dist-info/licenses/THIRD_PARTY_LICENSES", b"TPC notice\r\n")
    original = wheel.read_bytes()
    stage = tmp_path / "stage"
    release.validate(root, "v0.1.0", notice, stage)
    assert (stage / wheel.name).read_bytes() == original


def test_crlf_wheel_with_wrong_text_is_rejected(tmp_path):
    root, notice = artifacts(tmp_path)
    wheel = next((root / "wheel-windows-x86_64").iterdir())
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("benchbox_datagen-0.1.0.dist-info/METADATA", b"Name: benchbox-datagen\nVersion: 0.1.0\n\n")
        archive.writestr("benchbox_datagen-0.1.0.dist-info/licenses/THIRD_PARTY_LICENSES", b"Other notice\r\n")
    with pytest.raises(ValueError):
        release.validate(root, "v0.1.0", notice, tmp_path / "stage")
