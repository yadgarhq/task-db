"""`retention.tombstoneDays`, REQUIRED (ADR-1851 step 3, stage B4, yaadgaar 1038).

Step 1 (task-db#238) declared the key optional, so the parent chart could set
it while the `retention` block keeps `additionalProperties: false`. Step 3
makes it required, with no default in `values.yaml`, rendered as
`RETENTION_TOMBSTONE_DAYS`. So here a values file with the key in 1..3650
renders, a value outside it is refused naming the key, and a render without
the key is refused naming it.

`test_tombstone_retention.py` checks the rendered variable;
this file keeps step 1's schema cases, restated for step 3.

Assertions name the key, never helm's own sentence, which differs across helm
releases (see `test_values_schema.py`).
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

CHART = Path(__file__).resolve().parents[2] / "chart"
CI_VALUES = CHART / "ci" / "values.yaml"
KEY = "tombstoneDays"


def render(*arguments: str) -> subprocess.CompletedProcess[str]:
    binary = shutil.which("helm")
    assert binary, "helm is not on PATH; this suite renders the chart (ADR-0650)"
    return subprocess.run(
        [binary, "template", "tomb", str(CHART), "-f", str(CI_VALUES), *arguments],
        capture_output=True,
        text=True,
    )


def test_the_schema_requires_the_key_and_bounds_it() -> None:
    block = json.loads((CHART / "values.schema.json").read_text())["properties"]["retention"]
    assert block["properties"][KEY]["type"] == "integer"
    assert block["properties"][KEY]["minimum"] == 1
    assert block["properties"][KEY]["maximum"] == 3650
    assert KEY in block["required"]


def test_values_yaml_ships_no_default() -> None:
    values = yaml.safe_load((CHART / "values.yaml").read_text())
    assert KEY not in (values.get("retention") or {})


def test_a_value_of_30_renders() -> None:
    result = render("--set", f"retention.{KEY}=30")
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("days", ["1", "3650"])
def test_the_bounds_render(days: str) -> None:
    result = render("--set", f"retention.{KEY}={days}")
    assert result.returncode == 0, result.stderr


def test_an_absent_key_is_refused_at_render_naming_it() -> None:
    result = render("--set", f"retention.{KEY}=null")
    assert result.returncode != 0, "a render without the tombstone window succeeded"
    assert KEY in result.stderr, result.stderr


@pytest.mark.parametrize("bad", ["0", "3651", "-1"])
def test_a_value_outside_the_bound_is_refused_naming_it(bad: str) -> None:
    result = render("--set", f"retention.{KEY}={bad}")
    assert result.returncode != 0
    assert KEY in result.stderr, result.stderr


def test_a_non_integer_is_refused_naming_it() -> None:
    result = render("--set-string", f"retention.{KEY}=thirty")
    assert result.returncode != 0
    assert KEY in result.stderr, result.stderr
