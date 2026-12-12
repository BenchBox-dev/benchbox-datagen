import argparse
import hashlib
import json
import os
import shutil
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

from oracle_tpcdi_digest import REPORT, digest_tree, normalise_report


def verify_tree(root: Path, golden: dict, scale: int, release: str) -> None:
    expected = golden["scale_factors"][str(scale)]
    actual = digest_tree(root)
    report = (root / REPORT).read_bytes()
    generator = (
        f"Generator: benchbox-datagen {release} "
        f"(reproduces DIGen {golden['digen_version']} with {golden['pdgf_version']})\n"
    ).encode()
    if report.count(generator) != 1 or b"Java version:" in report or b"PDGF Version:" in report:
        raise ValueError(f"SF {scale}: unexpected generator identity in {REPORT}")
    canonical = normalise_report(report.replace(generator, f"PDGF Version: {golden['pdgf_version']}\n".encode()))
    actual[REPORT] = {"rows": canonical.count(b"\n"), "sha256": hashlib.sha256(canonical).hexdigest()}
    mismatches = sorted(name for name in expected.keys() | actual.keys() if expected.get(name) != actual.get(name))
    if mismatches:
        raise ValueError(f"SF {scale}: DIGen digest or row count mismatch: {mismatches}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--version")
    parser.add_argument("--full", action="store_true")
    args = parser.parse_args()
    release = version("benchbox-datagen")
    if args.version and release != args.version:
        raise ValueError(f"expected {args.version}, installed {release}")
    golden = json.loads((Path(__file__).resolve().parents[1] / "tests/data/tpcdi_digen_sha256.json").read_bytes())
    with TemporaryDirectory() as empty:
        os.environ["PATH"] = empty
        os.environ.pop("JAVA_HOME", None)
        if shutil.which("java"):
            raise RuntimeError("Java is still available")
        import benchbox_datagen

        for scale in (3, 5, 10, 100) if args.full else (3,):
            for threads in (1, 4, None) if args.full else (None,):
                with TemporaryDirectory() as directory:
                    root = Path(directory)
                    benchbox_datagen.write_source_files("tpcdi", scale, root, threads=threads)
                    verify_tree(root, golden, scale, release)
                    print(f"OK benchbox-datagen {release} SF {scale} threads={threads} without Java", flush=True)


if __name__ == "__main__":
    main()
