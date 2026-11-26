"""Load tunable parameters from configs/<name>.yaml as read-only mappings.

Owner: A (shared). Every stage reads its parameters here instead of hard-coding them.
"""

from __future__ import annotations

from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping

import yaml

from colombia_impo.common.config import PROJECT_ROOT

CONFIG_DIR = PROJECT_ROOT / "configs"


def load_params(name: str, config_dir: Path = CONFIG_DIR) -> Mapping[str, Any]:
    """Return configs/<name>.yaml as a read-only mapping (e.g. load_params("modeling"))."""
    path = config_dir / f"{name}.yaml"
    if not path.exists():
        raise FileNotFoundError(f"{path} not found")
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path} must contain a mapping at the top level")
    return MappingProxyType(data)
