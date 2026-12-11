"""Every package module imports cleanly, so stubs never break the build."""

import importlib
import pkgutil

import pytest

import colombia_impo

MODULES = sorted(
    info.name for info in pkgutil.walk_packages(colombia_impo.__path__, prefix="colombia_impo.")
)


@pytest.mark.parametrize("name", MODULES)
def test_module_imports(name: str) -> None:
    importlib.import_module(name)


def test_every_stage_package_exists() -> None:
    for stage in ("common", "pipeline", "benchmark", "modeling", "review", "incremental"):
        assert f"colombia_impo.{stage}" in MODULES
