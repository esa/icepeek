# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

import os
from pathlib import Path
from typing import Literal, Optional

import yaml
from pydantic import BaseModel, ConfigDict, Field


class TableEntry(BaseModel):
    name: str
    path: Optional[str] = None


class CatalogEntry(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    name: str
    base_path: Path
    autoload: bool = False
    tables: list[TableEntry] = []
    indexed_columns: Optional[list[str]] = None
    # None  → index all numeric fields (default)
    # []    → no indexes (minimum memory, full-table-scan at query time)
    # [...]  → index only the listed field names
    residual_filters_value: Literal["null", "true"] = Field(
        "true", alias="residual-filters_value"
    )
    # Content of `residual-filter` in /plan file-scan tasks (see README,
    # "Behaviour of residual-filters"):
    # "true" → bare JSON boolean true (default)
    # "null" → element omitted from each task


class StoreSettings(BaseModel):
    mode: Literal["memory", "file"] = "memory"
    dir: Path = Path("./store")
    # mode: "memory" → each catalog gets its own sqlite:///:memory: database
    # mode: "file"   → each catalog gets its own
    #                  <dir>/<catalog_name>_<yyyymmdd_hhmmss>.db file,
    #                  created automatically if `dir` doesn't exist. If
    #                  several timestamped files exist for a catalog, the
    #                  most recent one is used.


class PathMapping(BaseModel):
    origin: str       # path prefix as stored in the Iceberg metadata
    replacement: str  # prefix to use instead when serving data file paths to clients


class AppConfig(BaseModel):
    catalogs: list[CatalogEntry]
    prefix: Optional[str] = None
    # Optional, server-wide {prefix} path segment (e.g. "/v1/{prefix}/namespaces").
    # The REST spec marks {prefix} "required: true" but describes it as "an
    # optional prefix in the path" — some clients don't handle it well, so it
    # defaults to omitted (routes become /v1/namespaces/...). When set, it is
    # forced via GET /v1/config's `overrides.prefix` so compliant clients
    # (e.g. PyIceberg) include it automatically.
    store: StoreSettings = StoreSettings()
    path_mappings: list[PathMapping] = []
    path_mappings_file: Optional[Path] = None
    non_overlapping_candidates: list[str] = ["source_id", "observation_id"]
    # Column names that are checked for non-overlapping per-file bounds at ingest
    # time.  If a table contains such a column and the bounds are confirmed to be
    # non-overlapping, eq() on that column uses a MAX subquery (O log N) rather
    # than a range scan (O N/2).  Extend this list for other sort/partition keys.
    hot_reload_interval_seconds: int = Field(60, ge=0)
    # Every N seconds, config.yaml is re-parsed and every catalog's Iceberg
    # metadata is re-scanned; any catalog whose table list or a table's version
    # no longer matches what's loaded is rebuilt in the background and swapped
    # in without a restart. Default 60. Set to 0 to disable hot-reload entirely
    # (no background task started).


def load_config() -> AppConfig:
    config_path = Path(os.environ.get("ICEPEEK_CATALOG_CONFIG", "config.yaml"))
    with open(config_path) as f:
        data = yaml.safe_load(f)
    config = AppConfig.model_validate(data)

    if config.path_mappings_file:
        mappings_path = config.path_mappings_file
        if not mappings_path.is_absolute():
            mappings_path = config_path.parent / mappings_path
        with open(mappings_path) as f:
            mdata = yaml.safe_load(f)
        for m in mdata.get("mappings", []):
            config.path_mappings.append(PathMapping.model_validate(m))

    return config
