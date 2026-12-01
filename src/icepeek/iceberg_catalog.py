# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

import json
import logging
from dataclasses import dataclass, field
from pathlib import Path

from .settings import CatalogEntry

logger = logging.getLogger(__name__)


@dataclass
class TableMeta:
    name: str
    metadata_location: str
    metadata: dict


@dataclass
class IcebergCatalog:
    name: str
    tables: dict[str, TableMeta] = field(default_factory=dict)


def _find_metadata_file(table_path: Path) -> Path | None:
    metadata_dir = table_path / "metadata"
    if not metadata_dir.is_dir():
        return None
    hint = metadata_dir / "version-hint.text"
    if hint.exists():
        version = hint.read_text().strip()
        candidate = metadata_dir / f"v{version}.metadata.json"
        if candidate.exists():
            return candidate
    files = sorted(metadata_dir.glob("*.metadata.json"))
    return files[-1] if files else None


def _load_table(table_path: Path, name: str) -> TableMeta | None:
    meta_file = _find_metadata_file(table_path)
    if meta_file is None:
        logger.warning("No metadata found for table %s at %s", name, table_path)
        return None

    with open(meta_file) as f:
        metadata = json.load(f)

    return TableMeta(
        name=name,
        metadata_location=meta_file.as_uri(),
        metadata=metadata,
    )


def _autoload_catalog(catalog: IcebergCatalog, base_path: Path) -> None:
    # Find unique table directories: any dir whose metadata/ subdir has *.metadata.json files.
    table_paths: set[Path] = set()
    for meta_file in base_path.rglob("metadata/*.metadata.json"):
        table_paths.add(meta_file.parent.parent)

    # A catalog is now one flat namespace, so every table in it (regardless
    # of subfolder depth) is identified by its leaf directory name alone.
    # Two different subfolders producing the same leaf name is a genuine
    # collision that must be caught here, not silently resolved.
    seen: dict[str, Path] = {}
    for table_path in sorted(table_paths):
        name = table_path.name
        if name in seen:
            raise ValueError(
                f"Duplicate table name {name!r} in catalog {catalog.name!r}: "
                f"both {seen[name]} and {table_path} resolve to the same table name. "
                f"Table names must be unique within a catalog."
            )
        seen[name] = table_path

        if name in catalog.tables:
            continue  # an explicit `tables:` entry already takes priority
        meta = _load_table(table_path, name)
        if meta is None:
            continue
        catalog.tables[name] = meta
        logger.debug("Autoloaded table %s", name)


def _build_catalog(entry: CatalogEntry) -> IcebergCatalog:
    catalog = IcebergCatalog(name=entry.name)

    for table_entry in entry.tables:
        table_path = entry.base_path / (table_entry.path or table_entry.name)
        meta = _load_table(table_path, table_entry.name)
        if meta:
            catalog.tables[table_entry.name] = meta
            logger.debug("Loaded table %s", table_entry.name)

    if entry.autoload:
        _autoload_catalog(catalog, entry.base_path)

    return catalog
