# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Unit tests for iceberg_catalog._build_catalog / _autoload_catalog: pure
filesystem-derived table discovery, no Avro or SQL involved.

A catalog is now one flat namespace (the catalog name), so autoload no
longer derives namespace levels from subfolders — it just needs a unique
table name (the leaf directory) per catalog. Two different subfolders
resolving to the same leaf name is a genuine, previously-impossible
collision that must fail loudly.
"""

import json
from pathlib import Path

import pytest

from icepeek.iceberg_catalog import _build_catalog
from icepeek.settings import CatalogEntry, TableEntry


def _make_table(base: Path, *parts: str) -> None:
    table_dir = base.joinpath(*parts)
    (table_dir / "metadata").mkdir(parents=True)
    (table_dir / "metadata" / "00000-abc.metadata.json").write_text(
        json.dumps({"format-version": 2, "current-snapshot-id": None, "snapshots": []})
    )


def test_autoload_flat_table(tmp_path):
    _make_table(tmp_path, "mytable")
    entry = CatalogEntry(name="AAA", base_path=tmp_path, autoload=True)

    catalog = _build_catalog(entry)

    assert set(catalog.tables) == {"mytable"}


def test_autoload_nested_subfolder_still_flattens_to_catalog(tmp_path):
    _make_table(tmp_path, "sales", "orders")
    entry = CatalogEntry(name="AAA", base_path=tmp_path, autoload=True)

    catalog = _build_catalog(entry)

    # No more nested namespace: the table is just "orders" within catalog AAA.
    assert set(catalog.tables) == {"orders"}


def test_autoload_collision_raises(tmp_path):
    _make_table(tmp_path, "sales", "orders")
    _make_table(tmp_path, "marketing", "orders")
    entry = CatalogEntry(name="AAA", base_path=tmp_path, autoload=True)

    with pytest.raises(ValueError, match="orders"):
        _build_catalog(entry)


def test_explicit_table_takes_priority_over_autoload(tmp_path):
    _make_table(tmp_path, "orders")
    entry = CatalogEntry(
        name="AAA",
        base_path=tmp_path,
        autoload=True,
        tables=[TableEntry(name="orders", path="orders")],
    )

    catalog = _build_catalog(entry)

    assert set(catalog.tables) == {"orders"}
