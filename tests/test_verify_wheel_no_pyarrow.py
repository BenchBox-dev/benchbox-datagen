import ast
import importlib.util
import io
from pathlib import Path
import sys
import tarfile
import zipfile

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "tools" / "verify_wheel_no_pyarrow.py"
spec = importlib.util.spec_from_file_location("verify_wheel_no_pyarrow", SCRIPT)
verify = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verify)

VALID_NOTICE = (
    "Third-party notices\n"
    "TPC LEGAL NOTICE from tpcdsgen 4.0.0\n"
    "This document and associated source code (the Work) is a part of a\n"
    "benchmark specification maintained by the TPC.\n"
    "The TPC reserves all right, title, and interest to the Work.\n"
    "TPC-DERIVED FILES in benchbox-datagen (TPC-DS 4.0.0 and TPC-H kits)\n"
    "- crates/benchbox-datagen-core/src/tpcds_update/columns.rs: generated\n"
).encode("utf-8")

METADATA = b"Name: benchbox-datagen\nVersion: 0.1.0\n\n"


def make_wheel(path: Path, notice: bytes | None, metadata: bytes = METADATA) -> Path:
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("benchbox_datagen-0.1.0.dist-info/METADATA", metadata)
        if notice is not None:
            archive.writestr("benchbox_datagen-0.1.0.dist-info/licenses/THIRD_PARTY_LICENSES", notice)
    return path


def make_sdist(path: Path, notice: bytes | None, metadata: bytes = METADATA) -> Path:
    with tarfile.open(path, "w:gz") as archive:
        entries = [("PKG-INFO", metadata)]
        if notice is not None:
            entries.append(("THIRD_PARTY_LICENSES", notice))
        for name, data in entries:
            info = tarfile.TarInfo("benchbox_datagen-0.1.0/" + name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    return path


def test_wheel_and_sdist_with_matching_tpc_notice_pass(tmp_path):
    notice = tmp_path / "THIRD_PARTY_LICENSES"
    notice.write_bytes(VALID_NOTICE)
    wheel = make_wheel(tmp_path / "benchbox_datagen-0.1.0-cp311-abi3-win_arm64.whl", VALID_NOTICE.replace(b"\n", b"\r\n"))
    sdist = make_sdist(tmp_path / "benchbox_datagen-0.1.0.tar.gz", VALID_NOTICE)

    verify.verify_dist_notice(wheel, notice)
    verify.verify_dist_notice(sdist, notice)


def test_missing_or_mismatched_notice_is_rejected(tmp_path):
    notice = tmp_path / "THIRD_PARTY_LICENSES"
    notice.write_bytes(VALID_NOTICE)

    with pytest.raises(ValueError, match="missing"):
        verify.verify_dist_notice(make_wheel(tmp_path / "missing.whl", None), notice)
    with pytest.raises(ValueError, match="missing"):
        verify.verify_dist_notice(make_sdist(tmp_path / "missing.tar.gz", None), notice)
    with pytest.raises(ValueError, match="does not match"):
        verify.verify_dist_notice(make_wheel(tmp_path / "changed.whl", VALID_NOTICE + b"extra"), notice)
    with pytest.raises(ValueError, match="does not match"):
        verify.verify_dist_notice(make_sdist(tmp_path / "changed.tar.gz", VALID_NOTICE + b"extra"), notice)


def test_notice_without_required_tpc_legal_text_is_rejected(tmp_path):
    notice = tmp_path / "THIRD_PARTY_LICENSES"
    stripped = b"MIT License only\n"
    notice.write_bytes(stripped)
    wheel = make_wheel(tmp_path / "no-tpc.whl", stripped)

    with pytest.raises(ValueError, match="required TPC legal notice marker missing"):
        verify.verify_dist_notice(wheel, notice)


def test_wrong_package_metadata_and_archive_format_are_rejected(tmp_path):
    notice = tmp_path / "THIRD_PARTY_LICENSES"
    notice.write_bytes(VALID_NOTICE)
    wrong_meta = b"Name: other-package\nVersion: 0.1.0\n\n"

    with pytest.raises(ValueError, match="unexpected distribution metadata"):
        verify.verify_dist_notice(make_wheel(tmp_path / "wrong.whl", VALID_NOTICE, metadata=wrong_meta), notice)
    bogus = tmp_path / "benchbox_datagen-0.1.0.zip"
    bogus.write_bytes(b"")
    with pytest.raises(ValueError, match="unsupported distribution archive"):
        verify.verify_dist_notice(bogus, notice)


def test_script_imports_only_stdlib_and_benchbox_datagen():
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])
    allowed = set(sys.stdlib_module_names) | {"benchbox_datagen"}
    disallowed = imported - allowed
    assert not disallowed, f"non-stdlib dependencies found: {sorted(disallowed)}"


def test_expected_wrap_rejects_unexpected_wrapped_and_missing_wrap():
    assert verify.assert_expected_wrap("46", 1.0, True, "test") is True
    assert verify.assert_expected_wrap("1", 1.0, False, "test") is False
    with pytest.raises(AssertionError, match="wrapped=True does not match expected_wrap=False"):
        verify.assert_expected_wrap("1", 1.0, True, "test")
    with pytest.raises(AssertionError, match="wrapped=False does not match expected_wrap=True"):
        verify.assert_expected_wrap("46", 1.0, False, "test")


def test_split_tpcds_statements_matches_multi_part_delimiter_rules():
    text = "\nselect 1;\n\nselect 2;\n"
    assert verify.split_tpcds_statements(text) == ["select 1;", "select 2;"]
    single = "select 1;\n   \n"
    assert verify.split_tpcds_statements(single) == ["select 1;"]
