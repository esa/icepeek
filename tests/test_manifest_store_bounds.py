# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Regression test for ManifestStore's per-type Avro bound decoding
(_sql_type_for / _decode_bound in manifest_store.py).

Builds a real, synthetic Iceberg table (via generate_iceberg_metadata.py,
the same code path used in production) covering every numeric Iceberg type
the manifest store indexes — int, long, float, double, date — and checks
that bounds decode to real values (not silently None) and that eq() filters
actually prune correctly for each type.

Regression target: FloatType and DoubleType used to share the same 8-byte
struct format ("<d"), but a manifest's single-value-serialized float bound
is only 4 bytes. Unpacking a 4-byte buffer as an 8-byte double raised
struct.error, silently caught and turned into None by _decode_bound — so
every float column's bounds were always NULL, and any filter on a float
column silently matched zero files regardless of the actual data.
"""

import importlib.util
import json
from datetime import date as _date, datetime as _datetime, timedelta as _td
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pyiceberg.types import DateType, TimestamptzType

from icepeek.backends.sqlite.manifest_store import ManifestStore, table_key


def _load_sibling_module():
    """Import scripts/generate_iceberg_metadata.py regardless of cwd."""
    module_path = Path(__file__).resolve().parent.parent / "scripts" / "generate_iceberg_metadata.py"
    spec = importlib.util.spec_from_file_location("generate_iceberg_metadata", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gim = _load_sibling_module()

# (column name, pyarrow type, [value for file 1, value for file 2])
_COLUMNS = [
    ("v_int32", pa.int32(), [10, 20]),
    ("v_int64", pa.int64(), [1_000_000_000_000, 2_000_000_000_000]),
    ("v_float32", pa.float32(), [1.5, 2.5]),
    ("v_float64", pa.float64(), [1.5, 2.5]),
    ("v_date32", pa.date32(), [19000, 19010]),  # days since epoch
    ("v_ts", pa.timestamp("us"), [1_699_920_000_000_000, 1_700_006_400_000_000]),  # micros since epoch
]

# ISO-8601 string forms of the stored integer values, for the wire-literal
# tests. Derived from the same epoch numbers the fixture stores (not
# hardcoded dates) so they cannot drift from what is actually in lo_/hi_.
_EPOCH_DATE = _date(1970, 1, 1)
_EPOCH_DT = _datetime(1970, 1, 1)
DATE0_ISO = (_EPOCH_DATE + _td(days=19000)).isoformat()
DATE1_ISO = (_EPOCH_DATE + _td(days=19010)).isoformat()
TS0_ISO = (_EPOCH_DT + _td(microseconds=1_699_920_000_000_000)).isoformat()
TS1_ISO = (_EPOCH_DT + _td(microseconds=1_700_006_400_000_000)).isoformat()


@pytest.fixture(scope="module")
def bounds_store(tmp_path_factory):
    """Build a tiny real Iceberg table (two files, disjoint value ranges per
    column) and load it into an in-memory ManifestStore, once for the module."""
    dataset_dir = tmp_path_factory.mktemp("bounds_dataset")
    output_dir = tmp_path_factory.mktemp("bounds_output")

    schema = pa.schema([pa.field("id", pa.int64())] + [pa.field(name, dtype) for name, dtype, _ in _COLUMNS])

    for i in range(2):
        arrays = {"id": pa.array([i], type=pa.int64())}
        for name, dtype, values in _COLUMNS:
            # pa.array(..., type=dtype): a raw Python int for date32 or
            # timestamp("us") needs the explicit typed array — the implicit
            # conversion in pa.table() treats it as int32/int64 data.
            arrays[name] = pa.array([values[i]], type=dtype)
        pq.write_table(pa.table(arrays, schema=schema), dataset_dir / f"part-{i}.parquet")

    gim.generate(dataset_dir, output_dir, "bounds_test")

    metadata_file = sorted(output_dir.glob("metadata/*.metadata.json"))[-1]
    metadata_dict = json.loads(metadata_file.read_text())
    key = table_key("bounds_test")

    store = ManifestStore("sqlite:///:memory:")
    store.load_table(key, metadata_dict, metadata_location=metadata_file.as_uri())
    return store, key


def test_bounds_decode_to_real_values_not_none(bounds_store):
    from sqlalchemy import text

    store, key = bounds_store
    cols = ", ".join(f"lo_{name}, hi_{name}" for name, _, _ in _COLUMNS)
    with store._engine.connect() as conn:
        row = conn.execute(text(f'SELECT {cols} FROM "{key}"')).fetchall()

    # Every lo_/hi_ value for every row must have actually decoded — this is
    # exactly what silently failed for float32 before the fix.
    for r in row:
        for value in r:
            assert value is not None, f"a bound decoded to None in row {r}"


@pytest.mark.parametrize("name,_dtype,values", _COLUMNS, ids=[c[0] for c in _COLUMNS])
def test_eq_filter_prunes_correctly_per_type(bounds_store, name, _dtype, values):
    store, key = bounds_store
    present, absent = values[0], values[1] + (values[1] - values[0])  # a value outside both files' ranges

    matched = store.plan(key, {"type": "eq", "term": name, "value": present})
    assert len(matched) == 1, f"{name}: expected exactly 1 file matching the present value {present}"

    matched = store.plan(key, {"type": "eq", "term": name, "value": absent})
    assert len(matched) == 0, f"{name}: expected 0 files matching a value outside any file's range"


# ---------------------------------------------------------------------------
# Temporal literals: ISO-8601 strings on the wire, INTEGER in lo_/hi_/part_
# ---------------------------------------------------------------------------

def test_eq_with_iso_date_string_prunes_correctly(bounds_store):
    store, key = bounds_store
    matched = store.plan(key, {"type": "eq", "term": "v_date32", "value": DATE0_ISO})
    assert len(matched) == 1, "ISO date string must prune like the raw int does"
    matched = store.plan(key, {"type": "eq", "term": "v_date32", "value": "1999-01-01"})
    assert len(matched) == 0


def test_eq_with_iso_timestamp_string_prunes_correctly(bounds_store):
    store, key = bounds_store
    matched = store.plan(key, {"type": "eq", "term": "v_ts", "value": TS0_ISO})
    assert len(matched) == 1, "ISO timestamp string must prune like the raw int does"
    matched = store.plan(key, {"type": "eq", "term": "v_ts", "value": "2020-01-01T00:00:00"})
    assert len(matched) == 0


def test_in_list_with_iso_strings_prunes_correctly(bounds_store):
    store, key = bounds_store
    assert len(store.plan(key, {"type": "in", "term": "v_date32", "values": [DATE0_ISO, DATE1_ISO]})) == 2
    assert len(store.plan(key, {"type": "in", "term": "v_ts", "values": [TS0_ISO, TS1_ISO]})) == 2
    assert len(store.plan(key, {"type": "in", "term": "v_date32", "values": ["1999-01-01"]})) == 0


def test_numeric_literals_still_pass_through(bounds_store):
    """Already-numeric temporal literals must keep working — ISO-string
    support must not break clients sending raw epoch days/micros."""
    store, key = bounds_store
    assert len(store.plan(key, {"type": "eq", "term": "v_date32", "value": 19000})) == 1
    assert len(store.plan(key, {"type": "eq", "term": "v_ts", "value": 1_699_920_000_000_000})) == 1


@pytest.mark.parametrize(
    "term,bad_value",
    [
        ("v_date32", "2024-13-01"),              # impossible month
        ("v_date32", "not-a-date"),
        ("v_ts", "not-a-timestamp"),
        ("v_ts", "2023-11-14T00:00:00+00:00"),   # offset on plain timestamp → rejected
    ],
)
def test_invalid_temporal_string_raises_invalid_filter_error(bounds_store, term, bad_value):
    """Invalid temporal literals must raise InvalidFilterError (→ 400),
    never a bare ValueError (→ 500) from pyiceberg's helpers. Both eq and
    in-predicates must reject them."""
    from icepeek.backend import InvalidFilterError

    store, key = bounds_store
    with pytest.raises(InvalidFilterError):
        store.plan(key, {"type": "eq", "term": term, "value": bad_value})
    with pytest.raises(InvalidFilterError):
        store.plan(key, {"type": "in", "term": term, "values": [bad_value]})


# ---------------------------------------------------------------------------
# Partition filters (identity transform) on temporal columns
# ---------------------------------------------------------------------------

def _make_part_store(key, part_col, sql_type, values):
    """Store-level synthetic part_* fixture: the bounds table above is
    unpartitioned, and the generator derives Hive partition values from
    directory-name strings (unsuitable for typed date/timestamp values).
    Wires the maps plan() reads exactly the way load_table does for
    identity-transform partitions."""
    from sqlalchemy import Column, MetaData, Table, Text, insert

    store = ManifestStore("sqlite:///:memory:")
    meta = MetaData()
    table = Table(
        key,
        meta,
        Column("file_path", Text, primary_key=True),
        Column("data_file_json", Text),
        Column(f"part_{part_col}", sql_type),
    )
    table.create(store._engine)
    with store._engine.begin() as conn:
        conn.execute(insert(table), [
            {"file_path": f"file-{i}.parquet", "data_file_json": f"file-{i}.parquet", f"part_{part_col}": v}
            for i, v in enumerate(values)
        ])

    store._col_maps[key] = {}
    store._non_overlapping[key] = set()
    store._null_bounds[key] = set()
    store._part_maps[key] = {part_col: part_col}
    return store, key


def test_partition_eq_and_in_with_date_values():
    from sqlalchemy import Integer
    from icepeek.backend import InvalidFilterError

    store, key = _make_part_store("part_date_test", "day", Integer, [19000, 19010])
    store._part_type_maps[key] = {"day": DateType()}

    assert len(store.plan(key, {"type": "eq", "term": "day", "value": DATE0_ISO})) == 1
    assert len(store.plan(key, {"type": "eq", "term": "day", "value": DATE1_ISO})) == 1
    assert len(store.plan(key, {"type": "eq", "term": "day", "value": "1999-01-01"})) == 0
    assert len(store.plan(key, {"type": "in", "term": "day", "values": [DATE0_ISO, DATE1_ISO]})) == 2
    assert len(store.plan(key, {"type": "in", "term": "day", "values": ["1999-01-01"]})) == 0

    with pytest.raises(InvalidFilterError):
        store.plan(key, {"type": "eq", "term": "day", "value": "2024-13-01"})


def test_partition_eq_and_in_with_timestamptz_values():
    from sqlalchemy import BigInteger
    from icepeek.backend import InvalidFilterError

    store, key = _make_part_store("part_tz_test", "ts", BigInteger, [1_699_920_000_000_000, 1_700_006_400_000_000])
    store._part_type_maps[key] = {"ts": TimestamptzType()}

    # Offset REQUIRED for timestamptz — accepted when present...
    assert len(store.plan(key, {"type": "eq", "term": "ts", "value": TS0_ISO + "+00:00"})) == 1
    assert len(store.plan(key, {"type": "in", "term": "ts", "values": [TS0_ISO + "+00:00", TS1_ISO + "+00:00"]})) == 2
    # ...rejected when absent.
    with pytest.raises(InvalidFilterError):
        store.plan(key, {"type": "eq", "term": "ts", "value": TS0_ISO})


def test_col_types_populated_on_reload_false_skip_path(tmp_path):
    """_col_types must exist on the reload=False skip path too (a restarted
    file-mode server reuses the persisted physical table and skips ingest —
    the type map is pure Python state that must be rebuilt there, like
    col_map is). Builds the real table twice: once with reload=True against
    a persistent .db, then a fresh store with reload=False."""
    dataset_dir = tmp_path / "dataset"
    output_dir = tmp_path / "output"
    dataset_dir.mkdir()
    output_dir.mkdir()

    schema = pa.schema([pa.field("id", pa.int64()), pa.field("v_date32", pa.date32())])
    for i, days in enumerate([19000, 19010]):
        pq.write_table(
            pa.table({"id": pa.array([i], type=pa.int64()), "v_date32": pa.array([days], type=pa.date32())}, schema=schema),
            dataset_dir / f"part-{i}.parquet",
        )
    gim.generate(dataset_dir, output_dir, "reload_skip_test")

    metadata_file = sorted(output_dir.glob("metadata/*.metadata.json"))[-1]
    metadata_dict = json.loads(metadata_file.read_text())
    key = table_key("reload_skip_test")
    db_path = tmp_path / "store.db"
    url = f"sqlite:///{db_path}"

    # First run: normal ingest into a persistent database.
    store = ManifestStore(url)
    store.load_table(key, metadata_dict, metadata_location=metadata_file.as_uri())

    # Restart: fresh store, reload=False — must reuse the physical table
    # and still normalize ISO date literals in plan().
    store2 = ManifestStore(url)
    store2.load_table(key, metadata_dict, metadata_location=metadata_file.as_uri(), reload=False)
    assert "v_date32" in store2._col_types[key], "type map missing on reload=False skip path"
    assert len(store2.plan(key, {"type": "eq", "term": "v_date32", "value": DATE0_ISO})) == 1
    assert len(store2.plan(key, {"type": "eq", "term": "v_date32", "value": "1999-01-01"})) == 0


@pytest.mark.parametrize(
    "pred,term,value,expected",
    [
        # File 1's range is (19000..19000) days / (1_699_920e6 .. 1_699_920e6) µs,
        # file 2's is one day higher. Range semantics with a single-value
        # file: the predicate tests the file's hi bound for gt/gt-eq and the
        # lo bound for lt/lt-eq.
        ("gt", "v_date32", "1999-01-01", 2),        # before both files → both his exceed it
        ("gt", "v_date32", DATE0_ISO, 1),          # file 1's hi == value, file 2's exceeds
        ("gt-eq", "v_date32", DATE0_ISO, 2),
        ("lt", "v_date32", DATE1_ISO, 1),          # file 2's lo == value, not below it
        ("lt", "v_date32", DATE0_ISO, 0),
        ("lt-eq", "v_date32", DATE0_ISO, 1),
        ("gt", "v_ts", "2020-01-01T00:00:00", 2),
        ("gt-eq", "v_ts", TS0_ISO, 2),
        ("lt", "v_ts", TS1_ISO, 1),                # file 2's lo == value, not below it
        ("lt-eq", "v_ts", TS0_ISO, 1),
    ],
)
def test_range_predicates_with_iso_strings(bounds_store, pred, term, value, expected):
    """gt/lt/gt-eq/lt-eq with ISO-8601 literals — the most common client
    query shape (e.g. ts >= '2023-11-14T00:00:00')."""
    store, key = bounds_store
    matched = store.plan(key, {"type": pred, "term": term, "value": value})
    assert len(matched) == expected, f"{pred} {term} {value!r}: expected {expected}, got {len(matched)}"


def test_part_type_maps_filled_by_real_load_table(tmp_path):
    """End-to-end partition wiring: build a genuinely partitioned Iceberg
    table (physical date32 partition column, identity transform) through
    the real generate/load_table path, then filter by the partition field
    with an ISO date literal. The hand-wired partition tests above would
    still pass if load_table's _part_type_maps wiring broke; this one
    fails if the type map is not populated by the real load path."""
    dataset_dir = tmp_path / "dataset"
    output_dir = tmp_path / "output"
    dataset_dir.mkdir()
    output_dir.mkdir()

    # Physical partition column present in the files' data, with a Hive
    # key=value directory so the generator detects it as a partition key
    # (detection is by directory name; the value comes from the file data).
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("day", pa.date32())])
    for i, days in enumerate([19000, 19010]):
        sub = dataset_dir / "day=dummy"
        sub.mkdir(exist_ok=True)
        pq.write_table(
            pa.table(
                {"id": pa.array([i], type=pa.int64()), "day": pa.array([days], type=pa.date32())},
                schema=schema,
            ),
            sub / f"part-{i}.parquet",
        )

    gim.generate(dataset_dir, output_dir, "part_real_test")

    metadata_file = sorted(output_dir.glob("metadata/*.metadata.json"))[-1]
    metadata_dict = json.loads(metadata_file.read_text())
    key = table_key("part_real_test")

    store = ManifestStore("sqlite:///:memory:")
    store.load_table(key, metadata_dict, metadata_location=metadata_file.as_uri())

    # The wiring this test exists to guard: _part_type_maps must be filled
    # by load_table, not just by tests.
    assert "day" in store._part_type_maps.get(key, {}), "_part_type_maps not populated by load_table"

    # Partition eq/in with ISO date literals through the real load path.
    assert len(store.plan(key, {"type": "eq", "term": "day", "value": DATE0_ISO})) == 1
    assert len(store.plan(key, {"type": "in", "term": "day", "values": [DATE0_ISO, DATE1_ISO]})) == 2
    assert len(store.plan(key, {"type": "eq", "term": "day", "value": "1999-01-01"})) == 0

    from icepeek.backend import InvalidFilterError
    with pytest.raises(InvalidFilterError):
        store.plan(key, {"type": "eq", "term": "day", "value": "2024-13-01"})
