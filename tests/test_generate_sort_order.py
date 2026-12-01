# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Regression test for generate_iceberg_metadata.py's per-file sort_order_id.

Covers both of the script's file-registration code paths (plain and
Hive-partitioned), checking that each registered file's manifest entry
carries the table's real sort_order_id, not just metadata.json.

Regression target: `_register_files` (formerly `_register_with_hive_partitions`)
built each DataFile via PyIceberg's `parquet_file_to_data_file`, which
unconditionally hardcodes sort_order_id=None on every DataFile it returns.
The plain (non-Hive) path used `table.add_files()`, which offers no hook to
patch this either. So even though --sort-by correctly wrote the declared
sort order into metadata.json, every individual file's manifest entry was
still stamped unsorted (sort_order_id = None/0) regardless — the per-file
declaration that a spec-compliant reader (Spark, Trino, PyIceberg's own
client-side planner) actually checks when planning a scan.
"""

import importlib.util
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.table import StaticTable


def _load_sibling_module():
    """Import scripts/generate_iceberg_metadata.py regardless of cwd."""
    module_path = Path(__file__).resolve().parent.parent / "scripts" / "generate_iceberg_metadata.py"
    spec = importlib.util.spec_from_file_location("generate_iceberg_metadata", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gim = _load_sibling_module()


def _write_dataset(dataset_dir: Path, subdir: str | None = None) -> None:
    target = dataset_dir / subdir if subdir else dataset_dir
    target.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("v", pa.int64())])
    for i in range(2):
        pq.write_table(pa.table({"id": [i], "v": [i * 10]}, schema=schema), target / f"part-{i}.parquet")


def _sort_order_ids(output_dir: Path) -> list[int | None]:
    metadata_file = sorted((output_dir / "metadata").glob("*.metadata.json"))[-1]
    table = StaticTable.from_metadata(metadata_file.as_uri())
    ids = []
    for manifest in table.current_snapshot().manifests(table.io):
        for entry in manifest.fetch_manifest_entry(table.io):
            ids.append(entry.data_file.sort_order_id)
    return table.sort_order().order_id, ids


def test_sorted_table_stamps_order_id_on_every_file(tmp_path):
    dataset_dir = tmp_path / "dataset"
    output_dir = tmp_path / "output"
    _write_dataset(dataset_dir)

    gim.generate(dataset_dir, output_dir, "sorted_test", sort_by=[("v", gim.SortDirection.ASC)])

    table_order_id, file_order_ids = _sort_order_ids(output_dir)
    assert table_order_id != 0, "sort order should have a non-default ID once declared"
    assert file_order_ids == [table_order_id] * len(file_order_ids), (
        f"expected every file to carry the table's sort_order_id ({table_order_id}), got {file_order_ids}"
    )


def test_unsorted_table_stamps_zero_on_every_file(tmp_path):
    dataset_dir = tmp_path / "dataset"
    output_dir = tmp_path / "output"
    _write_dataset(dataset_dir)

    gim.generate(dataset_dir, output_dir, "unsorted_test")

    table_order_id, file_order_ids = _sort_order_ids(output_dir)
    assert table_order_id == 0
    assert file_order_ids == [0] * len(file_order_ids)


def test_hive_partitioned_sorted_table_stamps_order_id_on_every_file(tmp_path):
    dataset_dir = tmp_path / "dataset"
    output_dir = tmp_path / "output"
    _write_dataset(dataset_dir, subdir="region=001")

    gim.generate(dataset_dir, output_dir, "hive_sorted_test", sort_by=[("v", gim.SortDirection.ASC)])

    table_order_id, file_order_ids = _sort_order_ids(output_dir)
    assert table_order_id != 0
    assert file_order_ids == [table_order_id] * len(file_order_ids)
