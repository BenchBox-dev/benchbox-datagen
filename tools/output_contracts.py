import argparse
import ast
import contextlib
import hashlib
import io
import json
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "tests/data"
MANIFEST = ROOT / "contracts/output_contracts.txt"
IDS = ROOT / "crates/benchbox-datagen-core/src/output_contract_ids.txt"
RELEASED = DATA / "released_output_contracts.json"
CARGO = ROOT / "Cargo.toml"

DIGEST = re.compile(r"[0-9a-f]{64}")
LEGACY_CONSTANTS = re.compile(r"^const (GOLDENS|OPTION_GOLDENS|LEGACY_LF_SHA256): &\[.*?\] = &\[\n(.*?)^\];\n", re.S | re.M)
LEGACY_KINDS = {"GOLDENS": "goldens", "OPTION_GOLDENS": "option_goldens", "LEGACY_LF_SHA256": "legacy_lf_goldens"}

READ: set[str] = set()
LEGACY: dict[str, dict[str, list]] | None = None


def synthetic_names() -> list[str]:
    if LEGACY is not None:
        return sorted(LEGACY)
    return [path.stem for path in sorted((DATA / "goldens").glob("*.json"))]


def load(name: str):
    READ.add(name)
    return json.loads((DATA / name).read_text(encoding="utf-8"))


def canonical(value) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def nested(prefix: str, document: dict) -> dict[str, str]:
    return {f"{prefix}/{scale}/{name}": digest for scale, files in document.items() for name, digest in files.items()}


def flat(prefix: str, document: dict) -> dict[str, str]:
    return {f"{prefix}/{name}": digest for name, digest in document.items()}


def query_corpus(family: str) -> dict[str, str]:
    if not (DATA / "query_corpus_sha256.json").exists():
        return {}
    return flat("query_corpus", load("query_corpus_sha256.json")[family])


def query_draws(benchmark: str) -> dict[str, str]:
    entries = {}
    if not (DATA / "query_draws.json").exists():
        return entries
    for case in load("query_draws.json").get(benchmark, []):
        call = [case["function"], case["args"], case.get("kwargs", {})]
        entries[f"query_draw/{canonical(call)}"] = hashlib.sha256(canonical([*call, case["expected"]]).encode()).hexdigest()
    return entries


def part_boundaries(benchmark: str) -> dict[str, str]:
    if not (DATA / "part_boundaries.json").exists():
        return {}
    return {
        f"parts/{case}": hashlib.sha256(canonical([case, tables]).encode()).hexdigest()
        for case, tables in load("part_boundaries.json").get(benchmark, {}).items()
    }


def layout_outputs(benchmark: str) -> dict[str, str]:
    if not (DATA / "layout_outputs.json").exists():
        return {}
    return {
        f"layout/{case}": entry["sha256"]
        for case, entry in load("layout_outputs.json").get(benchmark, {}).items()
    }


def synthetic(name: str) -> dict[str, str]:
    entries = {}
    for kind, rows in (LEGACY[name] if LEGACY is not None else load(f"goldens/{name}.json")).items():
        for *fields, digest in rows:
            identity = fields[:-1] if kind == "option_goldens" else fields
            entries[f"{kind}/" + "/".join(str(field) for field in identity)] = digest
    return entries


def arrow_schemas(benchmark: str) -> dict[str, str]:
    schemas = load(f"{benchmark}_arrow_schemas.json")
    return {f"arrow_schema/{table}": hashlib.sha256(canonical(schema).encode()).hexdigest() for table, schema in schemas.items()}


def rowcount_gate() -> dict[str, str]:
    return {
        f"rowcount_gate/{scale}/{key}": hashlib.sha256(canonical([scale, key, value]).encode()).hexdigest()
        for scale, counts in load("tpcds_rowcount_gate.json").items()
        for key, value in counts.items()
    }


def tpcdi() -> dict[str, str]:
    return {
        f"digen/{scale}/{name}": entry["sha256"]
        for scale, files in load("tpcdi_digen_sha256.json")["scale_factors"].items()
        for name, entry in files.items()
    }


def tpcds_obt() -> dict[str, str]:
    return {f"obt/{mode}": entry["sha256"] for mode, entry in load("tpcds_obt_sf0.01_sha256.json")["modes"].items()}


def golden_entries() -> dict[str, dict[str, str]]:
    entries = {
        "tpch": {
            **nested("dbgen", load("tpch_dbgen_sha256.json")),
            **flat("refresh", load("tpch_refresh_sf0.01_sha256.json")),
            **arrow_schemas("tpch"),
            **query_corpus("tpch"),
            **part_boundaries("tpch"),
            **layout_outputs("tpch"),
        },
        "tpcds": {
            **nested("dsdgen", load("tpcds_dsdgen_sha256.json")),
            **nested("refresh", load("tpcds_refresh_sha256.json")),
            **arrow_schemas("tpcds"),
            **rowcount_gate(),
            **query_corpus("tpcds"),
            **query_draws("tpcds"),
            **part_boundaries("tpcds"),
        },
        "tpcdi": tpcdi(),
        "tpcds_obt": tpcds_obt(),
    }
    for name in synthetic_names():
        entries[name] = {
            **synthetic(name),
            **arrow_schemas(name),
            **query_draws(name),
            **part_boundaries(name),
            **layout_outputs(name),
        }
    for name, goldens in entries.items():
        bad = [key for key, digest in goldens.items() if not DIGEST.fullmatch(digest) or "\n" in key or "\t" in key]
        assert goldens and not bad, (name, bad[:3])
    return dict(sorted(entries.items()))


def contract_id(goldens: dict[str, str]) -> str:
    sha = hashlib.sha256()
    for name, digest in sorted(goldens.items()):
        sha.update(f"{name}\t{digest}\n".encode())
    return sha.hexdigest()


def contract_ids(entries: dict[str, dict[str, str]] | None = None) -> dict[str, str]:
    return {name: contract_id(goldens) for name, goldens in (entries or golden_entries()).items()}


def ids_text(entries: dict[str, dict[str, str]]) -> str:
    return "".join(f"{name} {digest}\n" for name, digest in contract_ids(entries).items())


def manifest_text(entries: dict[str, dict[str, str]]) -> str:
    return "".join(f"{name}\t{case}\t{digest}\n" for name, goldens in entries.items() for case, digest in sorted(goldens.items()))


def diff_manifests(old: dict[str, str], new: dict[str, str]) -> dict[str, list[str]]:
    return {
        "changed": sorted(case for case in old.keys() & new.keys() if old[case] != new[case]),
        "removed": sorted(old.keys() - new.keys()),
        "added": sorted(new.keys() - old.keys()),
    }


RELEASE_TAG = re.compile(r"v\d+\.\d+\.\d+")


def version_key(version: str) -> tuple[int, ...]:
    match = re.match(r"(\d+)\.(\d+)\.(\d+)", version)
    assert match, version
    return tuple(int(part) for part in match.groups())


def crate_version() -> str:
    match = re.search(r'^version = "([^"]+)"', CARGO.read_text(encoding="utf-8"), re.MULTILINE)
    assert match, CARGO
    return match.group(1)


def _unique_entries(pairs: list[tuple[str, object]]) -> dict[str, object]:
    entries = {}
    for key, value in pairs:
        if key in entries:
            raise ValueError(f"duplicate key in released output contracts: {key!r}")
        entries[key] = value
    return entries


def _released_document(text: str) -> dict[str, dict[str, dict[str, str]]]:
    return json.loads(text, object_pairs_hook=_unique_entries)


def released() -> dict[str, dict[str, dict[str, str]]]:
    READ.add(RELEASED.name)
    return _released_document(RELEASED.read_text(encoding="utf-8"))


def released_text(document: dict[str, dict[str, dict[str, str]]]) -> str:
    versions = ",\n".join(
        f" {json.dumps(version)}: {{\n"
        + ",\n".join(
            f"  {json.dumps(name)}: "
            + json.dumps(dict(sorted(goldens.items())), separators=(",", ":"))
            for name, goldens in sorted(benchmarks.items())
        )
        + "\n }"
        for version, benchmarks in sorted(document.items(), key=lambda item: version_key(item[0]))
    )
    return "{\n" + versions + "\n}\n"


@contextlib.contextmanager
def tag_checkout(tag: str):
    global DATA, LEGACY
    archive = subprocess.run(
        ["git", "archive", tag, "tests/data", "crates/benchbox-datagen-core/tests"], cwd=ROOT, capture_output=True, check=True
    ).stdout
    saved = DATA, LEGACY, set(READ)
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch)
        tarfile.open(fileobj=io.BytesIO(archive)).extractall(root, filter="data")
        DATA = root / "tests/data"
        LEGACY = None
        if not (DATA / "goldens").exists():
            LEGACY = {}
            for path in sorted((root / "crates/benchbox-datagen-core/tests").glob("*.rs")):
                found = {
                    LEGACY_KINDS[m.group(1)]: [list(row) for row in ast.literal_eval("[" + re.sub(r"//[^\n]*", "", m.group(2)) + "]")]
                    for m in LEGACY_CONSTANTS.finditer(path.read_text(encoding="utf-8"))
                }
                if found:
                    LEGACY[path.stem] = found
        try:
            yield
        finally:
            DATA, LEGACY = saved[0], saved[1]
            READ.clear()
            READ.update(saved[2])


def entries_at_tag(tag: str) -> dict[str, dict[str, str]]:
    with tag_checkout(tag):
        return golden_entries()


def exported_manifests() -> dict[str, dict[str, str]]:
    import benchbox_datagen

    return {name: benchbox_datagen.output_contract_manifest(name) for name in sorted(benchbox_datagen.output_contracts())}


def patch_violations(current: dict[str, dict[str, str]], previous: dict[str, dict[str, str]]) -> dict[str, dict[str, list[str]]]:
    violations = {}
    for name, goldens in previous.items():
        found = diff_manifests(goldens, current.get(name, {}))
        if found["changed"] or found["removed"]:
            violations[name] = {"changed": found["changed"], "removed": found["removed"]}
    return violations


def baseline_version(tags: list[str], version: str, recorded: set[str]) -> str | None:
    minor = version_key(version)[:2]
    candidates = {
        tag.removeprefix("v")
        for tag in tags
        if version_key(tag.removeprefix("v"))[:2] == minor and version_key(tag.removeprefix("v")) <= version_key(version)
    }
    if version not in recorded:
        candidates.discard(version)
    return max(candidates, key=version_key, default=None)


def previous_released_document(tags: list[str], version: str) -> dict | None:
    older = [tag for tag in tags if version_key(tag.removeprefix("v")) <= version_key(version)]
    for tag in sorted(older, key=lambda tag: version_key(tag.removeprefix("v")), reverse=True):
        document = released_document_at(tag)
        if document is not None:
            return document
    return None


def released_document_at(rev: str) -> dict | None:
    """The recorded released manifests committed at `rev`; None when `rev` predates the record."""
    if subprocess.run(["git", "rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}"], cwd=ROOT, capture_output=True).returncode != 0:
        raise ValueError(f"{rev} is not a commit in this checkout; fetch the base history")
    path = RELEASED.relative_to(ROOT).as_posix()
    if not subprocess.run(["git", "ls-tree", "--name-only", rev, "--", path], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip():
        return None
    shown = subprocess.run(["git", "show", f"{rev}:{path}"], cwd=ROOT, capture_output=True, text=True, check=True)
    return _released_document(shown.stdout)


def changed_released_versions(previous: dict, current: dict) -> list[str]:
    return sorted(version for version, manifests in previous.items() if current.get(version) != manifests)


def release_tags() -> list[str]:
    result = subprocess.run(["git", "tag", "--list", "v[0-9]*"], cwd=ROOT, capture_output=True, text=True, check=True)
    return [tag for tag in result.stdout.split() if RELEASE_TAG.fullmatch(tag)]


def comparison_tags(version: str, candidate_tag: str | None) -> list[str]:
    tags = release_tags()
    if candidate_tag is None:
        return tags
    # Cargo uses 1.2.3-rc.1 where the published wheel and tag use 1.2.3rc1.
    suffix = re.fullmatch(r"(\d+\.\d+\.\d+)-(alpha|beta|rc|a|b)\.?(\d+)", version)
    published = version
    if suffix:
        series, stage, number = suffix.groups()
        published = series + {"alpha": "a", "beta": "b"}.get(stage, stage) + number
    if candidate_tag != f"v{published}":
        raise ValueError(f"expected candidate tag v{published}, got {candidate_tag!r}")
    revisions = subprocess.run(
        ["git", "rev-parse", "HEAD", f"refs/tags/{candidate_tag}^{{commit}}"],
        cwd=ROOT, capture_output=True, text=True, check=True,
    )
    head, tagged = revisions.stdout.splitlines()
    if head != tagged:
        raise ValueError(f"{candidate_tag} does not name the checked-out commit")
    prior = [tag for tag in tags if version_key(tag[1:]) < version_key(version)]
    if not prior:
        raise ValueError(f"no preceding release tag for {candidate_tag}; fetch the release history")
    return prior


def main() -> int:
    parser = argparse.ArgumentParser(description="Regenerate or check the exported output contract manifest.")
    parser.add_argument("--check", action="store_true", help="fail when the committed manifest is stale")
    parser.add_argument(
        "--check-patch",
        action="store_true",
        help="fail when the installed library's exported manifests change or remove a case released in its minor series",
    )
    parser.add_argument(
        "--check-append-only",
        action="store_true",
        help="fail when a version recorded in the latest tag's (or, with --base, that revision's) released manifests differs from the one committed now",
    )
    parser.add_argument("--base", metavar="REV", help="compare --check-append-only against the manifests committed at REV, such as a pull request's base, instead of the latest tag")
    parser.add_argument("--candidate-tag", help="exclude the tag being published from patch and history baselines")
    parser.add_argument("--check-released", action="store_true", help="fail when a recorded released manifest differs from the one recomputed at its tag")
    parser.add_argument("--record", action="store_true", help="record the installed library's exported manifests as its version's released manifests")
    parser.add_argument("--released", nargs="+", metavar="TAG", help="write the released manifests recomputed at these tags")
    args = parser.parse_args()
    if args.check_patch:
        import benchbox_datagen

        version = benchbox_datagen.__version__
        if version != crate_version():
            print(f"the installed library is {version}, the checkout is {crate_version()}", file=sys.stderr)
            return 1
        baseline = baseline_version(comparison_tags(version, args.candidate_tag), version, set(released()))
        if baseline is None:
            print(f"no release of the {version} minor series is tagged; there is nothing to hold it to", file=sys.stderr)
            return 0
        if baseline not in released():
            print(f"v{baseline} is tagged but its manifests are not recorded in {RELEASED.name}", file=sys.stderr)
            return 1
        violations = patch_violations(exported_manifests(), released()[baseline])
        for name, found in violations.items():
            print(f"{name} (since v{baseline}): changed {found['changed'][:5]} removed {found['removed'][:5]}", file=sys.stderr)
        return 1 if violations else 0
    if args.check_append_only:
        try:
            if args.base is not None:
                if not args.base.strip():
                    raise ValueError("empty pull request base")
                previous = released_document_at(args.base)
            else:
                version = crate_version()
                previous = previous_released_document(comparison_tags(version, args.candidate_tag), version)
                if args.candidate_tag is not None and previous is None:
                    raise ValueError("no prior release manifest to compare against")
        except (ValueError, subprocess.CalledProcessError, json.JSONDecodeError) as error:
            print(f"cannot read the released manifests to compare against: {error}", file=sys.stderr)
            return 1
        changed = [] if previous is None else changed_released_versions(previous, released())
        for version in changed:
            print(f"the recorded manifests of {version} differ from those in the latest tag; released manifests are append-only", file=sys.stderr)
        return 1 if changed else 0
    if args.check_released:
        stale = [version for version, manifests in released().items() if entries_at_tag(f"v{version}") != manifests]
        for version in stale:
            print(f"the recorded manifest of {version} differs from the one recomputed at v{version}; run tools/output_contracts.py --released", file=sys.stderr)
        return 1 if stale else 0
    if args.record:
        import benchbox_datagen

        document = released()
        document[benchbox_datagen.__version__] = exported_manifests()
        RELEASED.write_text(released_text(document), encoding="utf-8", newline="\n")
        return 0
    entries = golden_entries()
    text = manifest_text(entries)
    if args.check:
        stale = [path for path, expected in ((MANIFEST, text), (IDS, ids_text(entries))) if path.read_text(encoding="utf-8") != expected]
        for path in stale:
            print(f"{path.relative_to(ROOT)} is stale; run tools/output_contracts.py", file=sys.stderr)
        return 1 if stale else 0
    if args.released:
        document = {tag.removeprefix("v"): entries_at_tag(tag) for tag in args.released}
        RELEASED.write_text(released_text(document), encoding="utf-8", newline="\n")
        return 0
    MANIFEST.write_text(text, encoding="utf-8", newline="\n")
    IDS.write_text(ids_text(entries), encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
