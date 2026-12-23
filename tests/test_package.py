"""The package as a whole: its version, and that a plain install can import it."""

import ast
import re
import sys
from importlib.metadata import requires
from pathlib import Path

import mcp_upload

# Imported only by a module or a branch that an extra is for.
OPTIONAL = {"redis", "opentelemetry"}


def test_version_is_a_string() -> None:
    assert isinstance(mcp_upload.__version__, str)
    assert mcp_upload.__version__


def test_the_core_imports_only_what_it_declares() -> None:
    # Both frameworks bring packages with them, so a missing dependency shows up only for
    # someone who installs the library alone.
    declared = {
        re.split(r"[^A-Za-z0-9_.-]", line)[0].lower().replace("-", "_")
        for line in requires("mcp-upload") or []
        if "extra ==" not in line
    }
    imported = set()
    for path in Path(mcp_upload.__file__).parent.glob("*.py"):  # not adapters/
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                imported |= {alias.name.split(".")[0] for alias in node.names}
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                imported.add(node.module.split(".")[0])
    assert imported - set(sys.stdlib_module_names) - OPTIONAL <= declared
