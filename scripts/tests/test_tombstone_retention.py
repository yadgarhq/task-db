"""`retention.tombstoneDays`, the tombstone erase window (stage B4, ADR-1721).

R-b in the ADR-0705 list (docs#290) and in yadgarhq/actions
`hooks/data/required-knobs.json` (actions#244): schema `required`, NO key in
`values.yaml`, and the estate sets it. `minimum` 1, `maximum` 3650, as
block-db B8. `chart/ci/values.yaml` states 30, so every offline render in
this repository renders a window.

The Rust half (`tests/chart_retention.rs`) reads the files; this half renders,
because CI's `cargo test` job has no helm and the `precommit` job does.
Assertions name the key, never helm's own sentence, which differs across helm
releases (see `test_values_schema.py`).
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

CHART = Path(__file__).resolve().parents[2] / "chart"
CI_VALUES = CHART / "ci" / "values.yaml"
VARIABLE = "RETENTION_TOMBSTONE_DAYS"


def render(*arguments: str) -> subprocess.CompletedProcess[str]:
    binary = shutil.which("helm")
    assert binary, "helm is not on PATH; this suite renders the chart (ADR-0650)"
    return subprocess.run(
        [binary, "template", "tombstones", str(CHART), "-f", str(CI_VALUES), *arguments],
        capture_output=True,
        text=True,
    )


def rendered_value(manifest: str) -> str:
    lines = manifest.splitlines()
    for i, line in enumerate(lines):
        if line.strip() == f"- name: {VARIABLE}":
            return lines[i + 1].strip()
    raise AssertionError(f"{VARIABLE} is not rendered at all")


def test_the_ci_value_renders_the_variable() -> None:
    result = render()
    assert result.returncode == 0, result.stderr
    assert rendered_value(result.stdout) == 'value: "30"'


@pytest.mark.parametrize("days", ["1", "90", "3650"])
def test_a_value_inside_the_bound_renders(days: str) -> None:
    result = render("--set", f"retention.tombstoneDays={days}")
    assert result.returncode == 0, result.stderr
    assert rendered_value(result.stdout) == f'value: "{days}"'


def test_a_render_without_the_key_is_refused_naming_it() -> None:
    result = render("--set", "retention.tombstoneDays=null")
    assert result.returncode != 0, "a render with no tombstone window succeeded"
    assert "tombstoneDays" in result.stderr, result.stderr
    assert "retention" in result.stderr, result.stderr


def test_a_render_without_the_block_is_refused() -> None:
    # The claim window's `required` renders first and names its own key, so
    # this asserts the refusal and the block only.
    result = render("--set", "retention=null")
    assert result.returncode != 0, "a render with no retention block succeeded"
    assert "retention" in result.stderr, result.stderr


@pytest.mark.parametrize("bad", ["0", "-1", "3651"])
def test_a_value_outside_the_bound_is_refused_naming_it(bad: str) -> None:
    result = render("--set", f"retention.tombstoneDays={bad}")
    assert result.returncode != 0, f"retention.tombstoneDays={bad} rendered"
    assert "tombstoneDays" in result.stderr, result.stderr


def test_a_value_that_is_not_an_integer_is_refused() -> None:
    result = render("--set-string", "retention.tombstoneDays=thirty")
    assert result.returncode != 0, "a non-integer window rendered"
    assert "tombstoneDays" in result.stderr, result.stderr
