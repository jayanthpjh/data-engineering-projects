"""Config loader shared by every pipeline module.

Reads conf/pipeline_config.yaml and exposes fully-qualified table names and
zone paths for the active profile. Keeping every name in one place means a
table rename or an ADLS path change touches exactly one file, and the same
code runs unchanged on Free Edition (Track A) or real Azure (Track B) by
flipping `active_profile`.
"""
from __future__ import annotations
import os
from dataclasses import dataclass
from functools import lru_cache

try:
    import yaml  # PyYAML
except ImportError as e:  # pragma: no cover
    raise ImportError("PyYAML required: pip install pyyaml") from e


def _config_path() -> str:
    # Resolve conf/pipeline_config.yaml relative to the repo, overridable via env
    # (handy on Databricks where the file may live in a Workspace/Repos path).
    override = os.environ.get("PIPELINE_CONFIG")
    if override:
        return override
    here = os.path.dirname(os.path.abspath(__file__))
    return os.path.normpath(os.path.join(here, "..", "..", "conf", "pipeline_config.yaml"))


@dataclass(frozen=True)
class Paths:
    raw_root: str
    checkpoint_root: str
    schema_root: str


class Config:
    def __init__(self, raw: dict):
        self._raw = raw
        self.catalog: str = raw["catalog"]
        self.schemas: dict = raw["schemas"]
        self.tables: dict = raw["tables"]
        self.streaming: dict = raw.get("streaming", {})
        profile_name = os.environ.get("PIPELINE_PROFILE", raw.get("active_profile", "free_edition"))
        self.profile_name = profile_name
        p = raw["profiles"][profile_name]
        self.paths = Paths(p["raw_root"], p["checkpoint_root"], p["schema_root"])

    # --- fully-qualified names: catalog.schema.table ---
    def table(self, key: str) -> str:
        schema_key = key.split("_", 1)[0]  # bronze_* / silver_* / gold_*
        schema = self.schemas[schema_key]
        return f"{self.catalog}.{schema}.{self.tables[key]}"

    def schema_fqn(self, layer: str) -> str:
        return f"{self.catalog}.{self.schemas[layer]}"

    # --- zone paths ---
    def raw_path(self, source: str) -> str:
        return f"{self.paths.raw_root}/{source}"

    def checkpoint_path(self, name: str) -> str:
        return f"{self.paths.checkpoint_root}/{name}"

    def schema_location(self, name: str) -> str:
        return f"{self.paths.schema_root}/{name}"


@lru_cache(maxsize=1)
def load_config() -> Config:
    with open(_config_path()) as f:
        return Config(yaml.safe_load(f))
