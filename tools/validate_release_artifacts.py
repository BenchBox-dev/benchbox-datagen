#!/usr/bin/env python3
"""Validate and stage the tested distributions downloaded from this workflow run."""

import argparse
from email.parser import BytesParser
from pathlib import Path
import re
import shutil
import tarfile
import zipfile


WHEELS = {
    "wheel-linux-x86_64-glibc", "wheel-linux-aarch64-glibc",
    "wheel-linux-x86_64-musl", "wheel-linux-aarch64-musl",
    "wheel-macos-arm64", "wheel-macos-x86_64",
    "wheel-windows-x86_64", "wheel-windows-arm64",
}


def validate(artifacts: Path, tag: str, notice: Path, stage: Path) -> None:
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+(?:(?:a|b|rc)[0-9]+)?", tag):
        raise ValueError(f"invalid release tag: {tag}")
    version = tag[1:]
    expected = WHEELS | {"sdist"}
    if {p.name for p in artifacts.iterdir()} != expected:
        raise ValueError("artifact set does not match the eight wheels and sdist")
    license_bytes = notice.read_bytes().replace(b"\r\n", b"\n")
    distributions = []
    for name in sorted(expected):
        directory = artifacts / name
        files = list(directory.iterdir())
        suffix = ".tar.gz" if name == "sdist" else ".whl"
        if len(files) != 1 or not files[0].is_file() or not files[0].name.endswith(suffix):
            raise ValueError(f"{name} must contain exactly one {suffix}")
        path = files[0]
        if name == "sdist":
            if path.name != f"benchbox_datagen-{version}.tar.gz":
                raise ValueError(f"sdist filename does not match tag: {path.name}")
            with tarfile.open(path, "r:gz") as archive:
                root = f"benchbox_datagen-{version}/"
                metadata = archive.extractfile(root + "PKG-INFO").read()
                license_content = archive.extractfile(root + "THIRD_PARTY_LICENSES").read()
        else:
            if not path.name.startswith(f"benchbox_datagen-{version}-"):
                raise ValueError(f"wheel filename does not match tag: {path.name}")
            with zipfile.ZipFile(path) as archive:
                info = f"benchbox_datagen-{version}.dist-info/"
                metadata = archive.read(info + "METADATA")
                license_content = archive.read(info + "licenses/THIRD_PARTY_LICENSES")
        fields = BytesParser().parsebytes(metadata)
        if fields.get("Name") != "benchbox-datagen" or fields.get("Version") != version:
            raise ValueError(f"distribution metadata does not match tag: {path.name}")
        if license_content.replace(b"\r\n", b"\n") != license_bytes:
            raise ValueError(f"TPC notice differs or is missing: {path.name}")
        distributions.append(path)
    if len({path.name for path in distributions}) != len(distributions):
        raise ValueError("duplicate distribution filenames")
    stage.mkdir(parents=True, exist_ok=False)
    for path in distributions:
        shutil.copyfile(path, stage / path.name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifacts", type=Path)
    parser.add_argument("tag")
    parser.add_argument("notice", type=Path)
    parser.add_argument("stage", type=Path)
    args = parser.parse_args()
    validate(args.artifacts, args.tag, args.notice, args.stage)
