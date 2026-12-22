import re
from pathlib import Path

WORKFLOWS = Path(__file__).resolve().parent.parent / ".github" / "workflows"


def benchbox_ref(name: str) -> str:
    match = re.search(r"^  BENCHBOX_REF: ([0-9a-f]{40})$", (WORKFLOWS / name).read_text(encoding="utf-8"), re.MULTILINE)
    assert match, name
    return match.group(1)


def test_ci_and_wheels_pin_the_same_benchbox_commit():
    assert benchbox_ref("ci.yml") == benchbox_ref("wheels.yml")


def test_wheels_workflow_verifies_no_pyarrow_targets_and_dist_notices():
    text = (WORKFLOWS / "wheels.yml").read_text(encoding="utf-8")
    assert "test: import" not in text
    assert text.count("test: no-pyarrow") == 3
    assert "tools/verify_wheel_no_pyarrow.py --dist-only --dist dist/*.whl" in text
    assert "tools/verify_wheel_no_pyarrow.py --dist-only --dist dist/*.tar.gz" in text
    assert "/work/tools/verify_wheel_no_pyarrow.py --dist /dist/*.whl" in text
    assert "tools/verify_wheel_no_pyarrow.py --dist dist/*.whl --data-dir tests/data" in text


def test_publish_is_gated_on_the_output_contract_guards_and_the_full_tpcdi_goldens():
    text = (WORKFLOWS / "wheels.yml").read_text(encoding="utf-8")
    publish = text.split("\n  publish:\n", 1)[1]
    assert "needs: [build, build-macos, sdist, output-contract-guard, tpcdi-goldens]" in publish
    assert publish.count("tools/output_contracts.py --check-patch") == 1
    assert publish.count("tools/output_contracts.py --check-append-only") == 1
    assert "tools/verify_tpcdi_wheel.py --full" in text.split("\n  tpcdi-goldens:\n", 1)[1].split("\n  publish:\n", 1)[0]


def test_tpcdi_oracle_workflow_is_dispatch_only():
    text = (WORKFLOWS / "tpcdi-oracle.yml").read_text(encoding="utf-8")
    on_block = text.split("\non:\n", 1)[1].split("\npermissions:", 1)[0]
    assert "workflow_dispatch:" in on_block
    for trigger in ("pull_request", "push", "schedule", "workflow_run", "workflow_call"):
        assert trigger not in on_block
    assert re.search(r"^env:\n  BENCHBOX_DIGEN_REF: [0-9a-f]{40}$", text, re.MULTILINE)


def test_only_the_dispatch_oracle_workflow_uses_java_or_digen():
    for workflow in sorted(WORKFLOWS.glob("*.yml")):
        if workflow.name == "tpcdi-oracle.yml":
            continue
        text = workflow.read_text(encoding="utf-8")
        for needle in ("setup-java", "DIGen", "digen", "oracle_tpcdi"):
            assert needle not in text, (workflow.name, needle)


def test_ci_compares_recorded_released_manifests_with_the_pull_request_base():
    text = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    step = text.split("keep every version the pull request base recorded", 1)[1].split("      - name:", 1)[0]
    assert "matrix.os == 'ubuntu-latest' && github.event_name == 'pull_request'" in step
    assert "BASE_SHA: ${{ github.event.pull_request.base.sha }}" in step
    assert 'output_contracts.py --check-append-only --base "$BASE_SHA"' in step
    assert text.count("fetch-depth: 0") >= 1
