"""`retention.claimDays`, declared and not yet required (ADR-1851 step 1).

Background B1 (#916, ADR-1841) makes the D9 claim replay window a schema-required
key with no default. ADR-1851 ships such a key in three releases. This is the
first: the schema declares and bounds the key, so the parent chart can set it,
but no template reads it and it is in no `required` list. task-db#217 renders it
as RETENTION_CLAIM_DAYS and adds it to `required` once the parent sets it.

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


def render(*arguments: str) -> subprocess.CompletedProcess[str]:
    binary = shutil.which("helm")
    assert binary, "helm is not on PATH; this suite renders the chart (ADR-0650)"
    return subprocess.run(
        [binary, "template", "claims", str(CHART), "-f", str(CI_VALUES), *arguments],
        capture_output=True,
        text=True,
    )


def test_a_render_without_the_key_still_succeeds() -> None:
    result = render()
    assert result.returncode == 0, result.stderr
    assert "RETENTION_CLAIM_DAYS" not in result.stdout, "no template reads the key yet"


@pytest.mark.parametrize("days", ["2", "30", "3650"])
def test_a_value_inside_the_bound_renders(days: str) -> None:
    result = render("--set", f"retention.claimDays={days}")
    assert result.returncode == 0, result.stderr
    assert "RETENTION_CLAIM_DAYS" not in result.stdout, "no template reads the key yet"


@pytest.mark.parametrize("bad", ["1", "0", "3651"])
def test_a_value_outside_the_bound_is_refused_naming_it(bad: str) -> None:
    result = render("--set", f"retention.claimDays={bad}")
    assert result.returncode != 0, f"retention.claimDays={bad} rendered"
    assert "claimDays" in result.stderr, result.stderr


def test_a_value_that_is_not_an_integer_is_refused() -> None:
    result = render("--set-string", "retention.claimDays=thirty")
    assert result.returncode != 0, "a non-integer window rendered"
    assert "claimDays" in result.stderr, result.stderr


def test_an_unknown_key_under_retention_is_refused() -> None:
    result = render("--set", "retention.claimDayz=30")
    assert result.returncode != 0, "a typo under retention rendered"
    assert "claimDayz" in result.stderr, result.stderr
