"""What the package declares keeps out what its code cannot run with.

Nothing is installed here: the declarations are read from the repository, so a
range that is widened again is told before a wheel carries it.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from packaging.requirements import Requirement

ROOT = Path(__file__).resolve().parents[2]


def _required() -> dict:
    lines = (line.strip() for line in (ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines())
    found = (Requirement(line) for line in lines if line and not line.startswith("#"))
    return {requirement.name: requirement.specifier for requirement in found}


@pytest.mark.parametrize("package, version", [
    # is_in() of a column in an imploded one is refused: a keyed write with newer_than fails
    ("polars", "1.27.1"),
    # a relation has no to_arrow_table() and no to_arrow_reader()
    ("duckdb", "1.4.3"),
])
def test_a_release_the_code_does_not_run_with_is_not_admitted(package, version):
    assert not _required()[package].contains(version)


def test_what_the_webshop_demo_imports_is_in_the_extra_demo():
    source = (ROOT / "supertable/demo/webshop/core.py").read_text(encoding="utf-8")
    assert re.search(r"^from tqdm import tqdm$", source, re.M)

    declared = re.search(r"^demo\s*=\s*\[(.*)\]$", (ROOT / "pyproject.toml").read_text(encoding="utf-8"), re.M)
    assert declared and re.search(r'"tqdm\b', declared.group(1))
    assert "supertable[demo]" in (ROOT / "supertable/demo/README.md").read_text(encoding="utf-8")
