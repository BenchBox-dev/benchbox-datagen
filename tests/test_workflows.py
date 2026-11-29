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
