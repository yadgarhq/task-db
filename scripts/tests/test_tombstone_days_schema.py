"""`retention.tombstoneDays`, declared OPTIONAL (ADR-1851 step 1, yaadgaar 1403).

The key is in `retention.properties` so a parent chart can set it: the block has
`additionalProperties: false`. It is NOT `required`, `values.yaml` ships no
default, and no template reads it yet (step 3, task-db#237, makes it required
and renders it). So here a values file with the key renders, one without it
still renders, and a value outside 1..3650 is refused naming the key.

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


def test_the_schema_declares_the_key_optional_and_bounded() -> None:
    block = json.loads((CHART / "values.schema.json").read_text())["properties"]["retention"]
    assert block["properties"][KEY]["type"] == "integer"
    assert block["properties"][KEY]["minimum"] == 1
    assert block["properties"][KEY]["maximum"] == 3650
    assert KEY not in block["required"]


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


def test_a_values_file_without_the_key_still_renders() -> None:
    result = render()
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("bad", ["0", "3651", "-1"])
def test_a_value_outside_the_bound_is_refused_naming_it(bad: str) -> None:
    result = render("--set", f"retention.{KEY}={bad}")
    assert result.returncode != 0
    assert KEY in result.stderr, result.stderr


def test_a_non_integer_is_refused_naming_it() -> None:
    result = render("--set-string", f"retention.{KEY}=thirty")
    assert result.returncode != 0
    assert KEY in result.stderr, result.stderr


def test_the_render_does_not_consume_the_key_yet() -> None:
    with_key = render("--set", f"retention.{KEY}=30")
    without = render()
    assert with_key.stdout == without.stdout
