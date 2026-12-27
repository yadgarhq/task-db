"""`retention.claimDays`, the D9 claim replay window (stage B1, ADR-1841).

R-b in the ADR-0705 list (docs#290) and in yadgarhq/actions
`hooks/data/required-knobs.json` (actions#244): schema `required`, NO key in
`values.yaml`, and the estate sets it. `chart/ci/values.yaml` states 30, so
every offline render in this repository renders a window.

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
VARIABLE = "RETENTION_CLAIM_DAYS"


def render(*arguments: str) -> subprocess.CompletedProcess[str]:
    binary = shutil.which("helm")
    assert binary, "helm is not on PATH; this suite renders the chart (ADR-0650)"
    return subprocess.run(
        [binary, "template", "claims", str(CHART), "-f", str(CI_VALUES), *arguments],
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


@pytest.mark.parametrize("days", ["2", "90", "3650"])
def test_a_value_inside_the_bound_renders(days: str) -> None:
    result = render("--set", f"retention.claimDays={days}")
    assert result.returncode == 0, result.stderr
    assert rendered_value(result.stdout) == f'value: "{days}"'


@pytest.mark.parametrize("absent", ["retention=null", "retention.claimDays=null"])
def test_a_render_without_the_key_is_refused_naming_it(absent: str) -> None:
    result = render("--set", absent)
    assert result.returncode != 0, "a render with no claim window succeeded"
    assert "claimDays" in result.stderr, result.stderr
    assert "retention" in result.stderr, result.stderr


@pytest.mark.parametrize("bad", ["1", "0", "3651"])
def test_a_value_outside_the_bound_is_refused_naming_it(bad: str) -> None:
    result = render("--set", f"retention.claimDays={bad}")
    assert result.returncode != 0, f"retention.claimDays={bad} rendered"
    assert "claimDays" in result.stderr, result.stderr


def test_a_value_that_is_not_an_integer_is_refused() -> None:
    result = render("--set-string", "retention.claimDays=thirty")
    assert result.returncode != 0, "a non-integer window rendered"
    assert "claimDays" in result.stderr, result.stderr
