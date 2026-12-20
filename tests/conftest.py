# ruff: noqa: INP001 - do not shadow the host's tests package
"""Import Core's source-only test fixtures and the plugin's unit-test modules."""

import sys
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

import mindroom

# Core's fleet checks out and installs the host in editable mode; its wheel omits these fixtures.
sys.path.insert(0, str(Path(mindroom.__file__).resolve().parents[2]))

# Unit tests use a fixed alias; the host loads the integration tests' plugin from its manifest.
spec = spec_from_file_location("right_now", Path(__file__).resolve().parents[1] / "__init__.py")
assert spec is not None
assert spec.loader is not None
sys.modules[spec.name] = package = module_from_spec(spec)
spec.loader.exec_module(package)
