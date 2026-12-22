import hashlib
import re
import sys
from pathlib import Path

import pytest

import benchbox_datagen

sys.path.insert(0, str(Path(__file__).parent.parent / "tools"))

import output_contracts
import synthetic_configs

BENCHMARKS = {"tpch", "tpcds", "tpcdi", "tpcds_obt", *synthetic_configs.names()}


def sha256_of(manifest: dict[str, str]) -> str:
    return hashlib.sha256("".join(f"{case}\t{digest}\n" for case, digest in sorted(manifest.items())).encode()).hexdigest()


def test_exported_manifests_match_the_committed_digests():
    entries = output_contracts.golden_entries()
    assert {name: benchbox_datagen.output_contract_manifest(name) for name in entries} == entries


def test_the_exported_id_is_the_hash_of_the_manifest():
    for name, manifest in output_contracts.golden_entries().items():
        assert benchbox_datagen.output_contract(name) == sha256_of(manifest)
    assert benchbox_datagen.output_contracts() == output_contracts.contract_ids()


def test_the_committed_manifest_is_current():
    expected = output_contracts.manifest_text(output_contracts.golden_entries())
    assert output_contracts.MANIFEST.read_text(encoding="utf-8") == expected
    ids = output_contracts.ids_text(output_contracts.golden_entries())
    assert output_contracts.IDS.read_text(encoding="utf-8") == ids


def test_every_benchmark_has_a_distinct_sha256_id():
    ids = benchbox_datagen.output_contracts()
    assert set(ids) == BENCHMARKS
    assert all(re.fullmatch(r"[0-9a-f]{64}", value) for value in ids.values())
    assert len(set(ids.values())) == len(ids)


@pytest.mark.parametrize("name", sorted(BENCHMARKS))
def test_the_lookups_agree_and_ignore_case(name):
    assert benchbox_datagen.output_contract(name) == benchbox_datagen.output_contracts()[name]
    assert benchbox_datagen.output_contract(name.upper()) == benchbox_datagen.output_contract(name)
    assert benchbox_datagen.output_contract_manifest(name.upper()) == benchbox_datagen.output_contract_manifest(name)


@pytest.mark.parametrize("function", ["output_contract", "output_contract_manifest"])
@pytest.mark.parametrize("name", ["nosuch", "", "tpc-h"])
def test_unknown_benchmark_is_rejected(function, name):
    with pytest.raises(ValueError, match="unknown benchmark"):
        getattr(benchbox_datagen, function)(name)


def test_every_committed_json_file_feeds_the_contracts():
    output_contracts.golden_entries()
    output_contracts.released()
    data = output_contracts.DATA
    committed = {str(path.relative_to(data)).replace("\\", "/") for path in data.rglob("*.json")}
    assert committed == output_contracts.READ


def test_adding_a_case_leaves_every_existing_digest_unchanged():
    entries = output_contracts.golden_entries()
    before = {case: digest for case, digest in entries["ssb"].items()}
    grown = {**entries, "ssb": {**entries["ssb"], "golden/tbl/10/lineorder": "f" * 64}}
    assert {case: digest for case, digest in grown["ssb"].items() if case in before} == before
    found = output_contracts.diff_manifests(before, grown["ssb"])
    assert found == {"changed": [], "removed": [], "added": ["golden/tbl/10/lineorder"]}
    assert output_contracts.contract_ids(grown)["ssb"] != output_contracts.contract_ids(entries)["ssb"]
    assert output_contracts.contract_ids(grown)["tpch"] == output_contracts.contract_ids(entries)["tpch"]


def test_changing_or_removing_a_case_is_detectable():
    manifest = benchbox_datagen.output_contract_manifest("ssb")
    case, other = sorted(manifest)[:2]
    changed = {**manifest, case: hashlib.sha256(manifest[case].encode()).hexdigest()}
    assert output_contracts.diff_manifests(manifest, changed)["changed"] == [case]
    removed = {key: value for key, value in manifest.items() if key != other}
    assert output_contracts.diff_manifests(manifest, removed)["removed"] == [other]
    assert sha256_of(changed) != sha256_of(manifest) != sha256_of(removed)


def test_changing_one_digest_changes_only_that_benchmarks_id():
    entries = output_contracts.golden_entries()
    before = output_contracts.contract_ids(entries)
    name, key = "ssb", next(iter(entries["ssb"]))
    entries["ssb"][key] = hashlib.sha256(entries["ssb"][key].encode()).hexdigest()
    after = output_contracts.contract_ids(entries)
    assert {benchmark for benchmark in before if before[benchmark] != after[benchmark]} == {name}


def test_released_manifests_are_exposed():
    released = benchbox_datagen.released_output_contracts()
    assert released == output_contracts.released()
    assert released
    for manifests in released.values():
        assert set(manifests) <= BENCHMARKS
        assert all(re.fullmatch(r"[0-9a-f]{64}", digest) for cases in manifests.values() for digest in cases.values())


def test_the_exported_manifests_only_add_to_the_baseline_release():
    tags = output_contracts.release_tags()
    version = benchbox_datagen.__version__
    baseline = output_contracts.baseline_version(tags, version, set(output_contracts.released()))
    if baseline is None:
        pytest.skip("no release tags are fetched; the release guards enforce the rule")
    assert baseline in output_contracts.released()
    assert not output_contracts.patch_violations(output_contracts.exported_manifests(), output_contracts.released()[baseline])


def test_the_baseline_is_the_latest_tag_of_the_minor_series_at_or_below_the_version():
    tags = ["v0.3.9", "v0.4.0", "v0.4.3", "v0.4.4", "v0.5.0"]
    assert output_contracts.baseline_version(tags, "0.4.5", set()) == "0.4.4"
    assert output_contracts.baseline_version(tags, "0.4.4", {"0.4.4"}) == "0.4.4"
    assert output_contracts.baseline_version(tags, "0.4.4", set()) == "0.4.3"
    assert output_contracts.baseline_version(tags, "0.6.0", set()) is None
    assert output_contracts.baseline_version(tags + ["v0.4.5"], "0.4.6", set()) == "0.4.5"
    assert output_contracts.baseline_version(tags, "0.4.5", {"0.4.4", "0.5.0"}) == "0.4.4"


def test_prerelease_tags_are_not_release_tags():
    assert output_contracts.version_key("0.4.5rc1") == (0, 4, 5)
    assert output_contracts.RELEASE_TAG.fullmatch("v0.4.5")
    assert not output_contracts.RELEASE_TAG.fullmatch("v0.4.5rc1")


@pytest.mark.parametrize(
    "document",
    [
        '{"0.4.0": {}, "0.4.0": {}}',
        '{"0.4.0": {"ssb": {}, "ssb": {}}}',
        r'{"0.4.0": {"ssb": {"case": "wrong", "cas\u0065": "original"}}}',
    ],
)
def test_released_manifests_reject_shadowed_entries(tmp_path, monkeypatch, document):
    record = tmp_path / output_contracts.RELEASED.name
    record.write_text(document, encoding="utf-8")
    monkeypatch.setattr(output_contracts, "RELEASED", record)
    with pytest.raises(ValueError, match="duplicate key"):
        output_contracts.released()


def test_a_changed_released_version_breaks_the_append_only_rule():
    previous = {"0.4.3": {"ssb": {"a": "1" * 64}}, "0.4.4": {"ssb": {"a": "2" * 64}}}
    assert output_contracts.changed_released_versions(previous, {**previous, "0.4.5": {"ssb": {"a": "3" * 64}}}) == []
    assert output_contracts.changed_released_versions(previous, {**previous, "0.4.4": {"ssb": {"a": "9" * 64}}}) == ["0.4.4"]
    assert output_contracts.changed_released_versions(previous, {"0.4.3": previous["0.4.3"]}) == ["0.4.4"]


def test_a_changed_or_removed_case_is_a_patch_violation():
    entries = output_contracts.golden_entries()
    previous = {name: dict(goldens) for name, goldens in entries.items()}
    assert not output_contracts.patch_violations(entries, previous)
    grown = {**entries, "ssb": {**entries["ssb"], "golden/new": "e" * 64}}
    assert not output_contracts.patch_violations(grown, previous)
    case = next(iter(entries["ssb"]))
    changed = {**entries, "ssb": {**entries["ssb"], case: "d" * 64}}
    assert output_contracts.patch_violations(changed, previous) == {"ssb": {"changed": [case], "removed": []}}
    removed = {**entries, "ssb": {key: value for key, value in entries["ssb"].items() if key != case}}
    assert output_contracts.patch_violations(removed, previous) == {"ssb": {"changed": [], "removed": [case]}}
    assert output_contracts.patch_violations({}, previous).keys() == previous.keys()


def test_the_manifest_regenerates_at_a_tag():
    tags = output_contracts.release_tags()
    if "v0.4.4" not in tags:
        pytest.skip("v0.4.4 is not fetched")
    entries = output_contracts.entries_at_tag("v0.4.4")
    assert set(entries) == BENCHMARKS
    assert all(entries[name] for name in BENCHMARKS)


def test_every_release_since_0_4_0_is_recorded_and_only_vector_search_changed_between_them():
    released = benchbox_datagen.released_output_contracts()
    versions = list(released)
    assert versions[:5] == ["0.4.0", "0.4.1", "0.4.2", "0.4.3", "0.4.4"]
    changed = set()
    for old, new in zip(versions, versions[1:]):
        for name in BENCHMARKS:
            diff = output_contracts.diff_manifests(released[old][name], released[new][name])
            if diff["changed"] or diff["removed"]:
                changed.add((old, new, name))
    assert changed == {("0.4.2", "0.4.3", "vector_search"), ("0.4.3", "0.4.4", "vector_search")}


PART_BOUNDARY_BENCHMARKS = {"tpch", "tpcds", *synthetic_configs.names()}


def boundary_document():
    return output_contracts.load("part_boundaries.json")


def test_every_table_benchmark_has_part_boundary_cases():
    document = boundary_document()
    assert set(document) == PART_BOUNDARY_BENCHMARKS
    for name in ("tpch", "tpcds"):
        assert set(document[name]) == {f"{parts}/{scale}" for parts in (2, 4, 8) for scale in (1, 10, 100)}
    for name in PART_BOUNDARY_BENCHMARKS:
        cases = {case for case in benchbox_datagen.output_contract_manifest(name) if case.startswith("parts/")}
        assert cases == {f"parts/{case}" for case in document[name]}


def test_the_committed_part_boundaries_are_what_the_library_splits():
    for name, cases in boundary_document().items():
        for case, tables in cases.items():
            parts, scale = case.split("/")
            found = benchbox_datagen.part_ranges(name, float(scale), int(parts))
            assert {table: [list(rows) for rows in ranges] for table, ranges in found.items()} == tables, (name, case)


def test_part_boundaries_cover_every_table_without_gaps():
    for name, cases in boundary_document().items():
        for case, tables in cases.items():
            parts = int(case.split("/")[0])
            for table, ranges in tables.items():
                assert len(ranges) == parts, (name, case, table)
                split = [rows for rows in ranges if rows[1] > rows[0]]
                assert all(a[1] == b[0] for a, b in zip(split, split[1:])), (name, case, table)
                assert not split or split[0][0] == 0


def shifted_boundaries(monkeypatch, benchmark, case, table):
    real = output_contracts.load

    def load(name):
        document = real(name)
        if name == "part_boundaries.json":
            ranges = document[benchmark][case][table]
            ranges[0][1] -= 1
            ranges[1][0] -= 1
        return document

    monkeypatch.setattr(output_contracts, "load", load)


@pytest.mark.parametrize(("benchmark", "case", "table"), [("tpch", "4/10", "lineitem"), ("tpcds", "8/100", "store_sales"), ("ssb", "4/1", "lineorder")])
def test_the_patch_guard_rejects_a_moved_part_boundary(monkeypatch, benchmark, case, table):
    previous = output_contracts.golden_entries()
    shifted_boundaries(monkeypatch, benchmark, case, table)
    current = output_contracts.golden_entries()
    assert output_contracts.patch_violations(current, previous) == {benchmark: {"changed": [f"parts/{case}"], "removed": []}}
    assert output_contracts.contract_ids(current)[benchmark] != output_contracts.contract_ids(previous)[benchmark]


def test_adding_a_part_boundary_case_is_not_a_patch_violation():
    previous = output_contracts.golden_entries()
    grown = {**previous, "tpch": {**previous["tpch"], "parts/16/1": "f" * 64}}
    assert output_contracts.patch_violations(grown, previous) == {}


def _git(repo: Path, *args: str) -> str:
    import subprocess

    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()


@pytest.fixture
def history(tmp_path, monkeypatch):
    """A repository whose tag records 0.1.0 and whose base commit additionally records the untagged 0.2.0."""
    import json

    released = tmp_path / "tests/data/released_output_contracts.json"
    released.parent.mkdir(parents=True)
    (tmp_path / "Cargo.toml").write_text('version = "0.2.0"\n', encoding="utf-8")
    monkeypatch.setattr(output_contracts, "ROOT", tmp_path)
    monkeypatch.setattr(output_contracts, "DATA", released.parent)
    monkeypatch.setattr(output_contracts, "RELEASED", released)
    monkeypatch.setattr(output_contracts, "CARGO", tmp_path / "Cargo.toml")
    _git(tmp_path, "init", "-q")
    document = {"0.1.0": {"tpch": {"a": "1" * 64}}}
    released.write_text(json.dumps(document), encoding="utf-8")
    _git(tmp_path, "add", "-A")
    _git(tmp_path, "commit", "-qm", "release")
    _git(tmp_path, "tag", "v0.1.0")
    document["0.2.0"] = {"tpch": {"a": "1" * 64, "b": "2" * 64}}
    released.write_text(json.dumps(document), encoding="utf-8")
    _git(tmp_path, "commit", "-qam", "record 0.2.0")
    base = _git(tmp_path, "rev-parse", "HEAD")

    def check(candidate: dict | None, *extra: str) -> int:
        if candidate is not None:
            released.write_text(json.dumps(candidate), encoding="utf-8")
        monkeypatch.setattr(sys, "argv", ["output_contracts.py", "--check-append-only", *extra])
        return output_contracts.main()

    return check, document, base


@pytest.mark.parametrize("args", [(), ("--base", "HEAD")])
def test_ambiguous_contract_history_cannot_establish_an_append_only_update(history, capsys, args):
    check, document, _ = history
    root = output_contracts.ROOT
    original = output_contracts.RELEASED.read_text(encoding="utf-8")
    output_contracts.RELEASED.write_text('{"0.1.0": {}, ' + original[1:], encoding="utf-8")
    _git(root, "commit", "-qam", "record conflicting contracts")
    _git(root, "tag", "v0.2.0")
    assert check(document, *args) == 1
    assert "duplicate key" in capsys.readouterr().err


def test_an_unreadable_tag_cannot_fall_back_to_an_older_contract(history):
    with pytest.raises(ValueError, match="not a commit"):
        output_contracts.previous_released_document(["v0.1.0", "v0.2.0"], "0.2.0")


def test_empty_explicit_base_cannot_select_tag_history(history, capsys):
    check, document, _ = history
    assert check(document, "--base", "") == 1
    assert "empty pull request base" in capsys.readouterr().err


def test_publication_compares_with_the_preceding_release(history, capsys, monkeypatch):
    check, document, _ = history
    root = output_contracts.ROOT
    monkeypatch.setattr(output_contracts, "crate_version", lambda: "0.2.0")
    del document["0.1.0"]
    output_contracts.RELEASED.write_text(output_contracts.canonical(document), encoding="utf-8")
    _git(root, "commit", "-qam", "omit previous history")
    _git(root, "tag", "v0.2.0")
    assert check(document, "--candidate-tag", "v0.2.0") == 1
    assert "0.1.0" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("candidate", "tag"),
    [("0.1.1", "v0.1.1"), ("0.1.1-rc.1", "v0.1.1rc1"), ("0.1.1-alpha.2", "v0.1.1a2"), ("0.1.1-beta.3", "v0.1.1b3")],
)
def test_patch_guard_uses_stable_history_for_release_and_prerelease_tags(history, candidate, tag):
    _git(output_contracts.ROOT, "tag", tag)
    tags = output_contracts.comparison_tags(candidate, tag)
    assert output_contracts.baseline_version(tags, candidate, {"0.1.0", candidate}) == "0.1.0"


def test_publication_rejects_an_unrelated_checkout(history):
    with pytest.raises(ValueError, match="checked-out commit"):
        output_contracts.comparison_tags("0.1.0", "v0.1.0")


def test_pull_request_base_rejects_a_removed_untagged_version(history, capsys):
    check, document, base = history
    candidate = {"0.1.0": document["0.1.0"]}
    assert check(candidate) == 0  # the latest tag alone cannot see the dropped 0.2.0
    assert check(candidate, "--base", base) == 1
    assert "0.2.0" in capsys.readouterr().err


def test_pull_request_base_rejects_a_changed_recorded_version(history, capsys):
    check, document, base = history
    candidate = {**document, "0.2.0": {"tpch": {"a": "1" * 64, "b": "3" * 64}}}
    assert check(candidate, "--base", base) == 1
    assert "0.2.0" in capsys.readouterr().err
    candidate = {**document, "0.1.0": {"tpch": {"a": "9" * 64}}}
    assert check(candidate, "--base", base) == 1


def test_pull_request_base_allows_an_appended_version(history):
    check, document, base = history
    assert check({**document, "0.3.0": {"tpch": {"a": "1" * 64}}}, "--base", base) == 0
    assert check(document, "--base", base) == 0


def test_pull_request_base_fails_closed_when_its_history_is_missing(history, capsys):
    check, document, _ = history
    assert check(document, "--base", "f" * 40) == 1
    assert "not a commit" in capsys.readouterr().err
