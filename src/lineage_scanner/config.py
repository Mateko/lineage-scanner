"""Scanner configuration (validated with pydantic).

Resolution order (later wins): defaults -> config file -> CLI / API overrides.
The config file is ``--config PATH`` or the first of ``.lineage-scanner.yml``,
``.lineage-scanner.yaml``, ``.lineage-scanner.toml`` or the
``[tool.lineage-scanner]`` table of ``pyproject.toml`` found in the scan root.
"""

from __future__ import annotations

import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError

CONFIG_FILENAMES = (".lineage-scanner.yml", ".lineage-scanner.yaml", ".lineage-scanner.toml")


class ConfigError(ValueError):
    """Raised for unreadable or invalid configuration."""


class ScanConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    project: str | None = Field(default=None, description="Job namespace; defaults to the root folder name")
    include: tuple[str, ...] = Field(default=(), description="gitignore-style globs to include (default: all)")
    exclude: tuple[str, ...] = Field(default=(), description="Extra gitignore-style globs to exclude")
    respect_gitignore: bool = True
    max_file_size_kb: int = Field(default=2048, gt=0)
    follow_symlinks: bool = False
    sql_dialect: str | None = Field(default=None, description="sqlglot dialect tried first (e.g. snowflake)")
    sql_namespace: str = Field(default="warehouse", description="Namespace for tables without a known system")
    column_lineage: bool = True
    infer_schemas: bool = Field(
        default=True, description="Learn table schemas from DDL, dbt models/properties/artifacts and seeds"
    )
    schema_files: tuple[Path, ...] = Field(
        default=(), description="Schema files: dbt catalog/manifest, JSON/YAML table mappings, CSV, DDL"
    )
    cross_module: bool = Field(
        default=True, description="Follow Python data-flow into functions imported from other project modules"
    )
    parser_backend: Literal["auto", "lexical", "treesitter"] = "auto"
    include_dynamic: bool = Field(default=True, description="Report sources whose name is only known at runtime")
    include_literals: bool = Field(default=True, description="Classify free-standing string literals")
    infer_cooccurrence: bool = Field(default=True, description="Low-confidence flows for unexplained writes")
    min_confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    workers: int | None = Field(default=None, ge=1)
    rule_files: tuple[Path, ...] = ()
    disabled_rules: tuple[str, ...] = Field(default=(), description="Glob patterns of rule ids to disable")
    load_plugins: bool = True
    areas_file: Path | None = Field(
        default=None, description="Areas of the Entitix import file (default: .lineage-areas.yml in the scan root)"
    )
    cache: bool = Field(default=False, description="Reuse results of unchanged files between scans")
    cache_dir: Path | None = Field(default=None, description="Cache directory (default: the per-user cache)")

    @classmethod
    def load(cls, root: Path, path: Path | None = None, overrides: Mapping[str, Any] | None = None) -> ScanConfig:
        data: dict[str, Any] = {}
        config_path = path or _discover(root if root.is_dir() else root.parent)
        if config_path is not None:
            data.update(_read(config_path))
            base = config_path.parent
            for key in ("rule_files", "schema_files"):
                data[key] = [str((base / p).resolve()) for p in data.get(key, [])]
            for key in ("cache_dir", "areas_file"):
                if data.get(key):
                    data[key] = str((base / str(data[key])).resolve())
        data.update({k: v for k, v in (overrides or {}).items() if v is not None})
        try:
            return cls.model_validate(data)
        except ValidationError as error:
            raise ConfigError(f"Invalid configuration: {error}") from error

    def project_name(self, root: Path) -> str:
        return self.project or (root.resolve().name if root.resolve().is_dir() else root.resolve().parent.name)


def _discover(root: Path) -> Path | None:
    for name in CONFIG_FILENAMES:
        candidate = root / name
        if candidate.is_file():
            return candidate
    pyproject = root / "pyproject.toml"
    if pyproject.is_file() and "lineage-scanner" in _toml(pyproject).get("tool", {}):
        return pyproject
    return None


def _read(path: Path) -> dict[str, Any]:
    try:
        if path.name == "pyproject.toml":
            section = _toml(path).get("tool", {}).get("lineage-scanner", {})
        elif path.suffix == ".toml":
            section = _toml(path)
        else:
            section = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except (OSError, yaml.YAMLError, tomllib.TOMLDecodeError) as error:
        raise ConfigError(f"Cannot read config {path}: {error}") from error
    if not isinstance(section, dict):
        raise ConfigError(f"Config {path} must contain a mapping")
    return {key.replace("-", "_"): value for key, value in section.items()}


def _toml(path: Path) -> dict[str, Any]:
    with path.open("rb") as handle:
        return tomllib.load(handle)
