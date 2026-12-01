# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Manifest store: preloads Iceberg manifest entries at startup into a SQL database
and answers file-pruning queries without reading Avro files at query time.

Each catalog gets its own SQLite database — in-memory or a persistent file,
selected via `store.mode` in config.yaml. A catalog is one flat Iceberg
namespace, so within a catalog's database one SQL table is created per
Iceberg table, named directly after the table (no namespace prefix needed —
each catalog already has its own database).

Columns:
    file_path TEXT PRIMARY KEY
    record_count BIGINT
    file_size_in_bytes BIGINT
    spec_id INT
    data_file_json TEXT            (RESTDataFile JSON without bounds — built once at load time)
    lo_<field_name> <sql_type>     lower bound for each numeric Iceberg field
    hi_<field_name> <sql_type>     upper bound for each numeric Iceberg field
    part_<partition_name> <type>   value of each identity-transform partition field

Numeric bounds are stored in lo_*/hi_* columns for SQL pruning but are intentionally
omitted from data_file_json to reduce memory usage.  Server-side planning already
returns only matching files, so clients do not need file-level bounds for further
pruning.

Partition values (identity transform only) are stored in part_* columns and written
into data_file_json["partition"] (as a positional list per the REST spec) so that
clients receive the correct values even when the partition column is virtual (not
present in the Parquet files).
"""

from __future__ import annotations

import json
import logging
import math
import struct
from typing import Any

from pathlib import Path

from sqlalchemy import (
    BigInteger,
    Column,
    Double,
    Index,
    Integer,
    MetaData,
    Table,
    Text,
    create_engine,
    text,
)
from sqlalchemy.pool import StaticPool

from pyiceberg.avro.file import AvroFile
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.types import (
    DateType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    TimestampType,
    TimestamptzType,
)
from pyiceberg.utils.datetime import (
    date_str_to_days,
    timestamp_to_micros,
    timestamptz_to_micros,
)

from ...backend import InvalidFilterError

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Type helpers
# ---------------------------------------------------------------------------

def _sql_type_for(iceberg_type: Any):
    """Return (SQLAlchemy column type, struct format char) for numeric Iceberg types.
    Returns None for types that don't support meaningful range bounds."""
    if isinstance(iceberg_type, (LongType, TimestampType, TimestamptzType)):
        return BigInteger(), "<q"
    if isinstance(iceberg_type, IntegerType):
        return Integer(), "<i"
    if isinstance(iceberg_type, FloatType):
        return Double(), "<f"
    if isinstance(iceberg_type, DoubleType):
        return Double(), "<d"
    if isinstance(iceberg_type, DateType):
        return Integer(), "<i"
    return None, None


def _part_sql_type(iceberg_type: Any):
    """Return a SQLAlchemy column type for a partition field of any Iceberg type."""
    from pyiceberg.types import StringType, UUIDType, BooleanType, FixedType, BinaryType
    if isinstance(iceberg_type, (StringType, UUIDType, BooleanType, FixedType, BinaryType)):
        return Text()
    sql_t, _ = _sql_type_for(iceberg_type)
    return sql_t if sql_t is not None else Text()


def _decode_bound(fmt: str, raw: bytes) -> int | float | None:
    try:
        return struct.unpack_from(fmt, raw)[0]
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Expression → SQL WHERE fragment
# ---------------------------------------------------------------------------

def _extract_term(raw: Any) -> str | None:
    """Return the field name from a term node (plain string or reference
    dict).

    Transform terms ({"type": "transform", ...}) are spec-valid but have
    no lo_/hi_ representation — the col_map lookup in _expr_to_sql then
    returns None (include-all), which is the intended valid-but-
    unsupported fallback. A term that is neither a string nor a dict is a
    wrong shape; callers reject it via _require_term."""
    if isinstance(raw, str):
        return raw
    if isinstance(raw, dict):
        return raw.get("value") if raw.get("type") == "reference" else None
    return None


def _truncate_repr(raw: Any, limit: int = 64) -> str:
    """Short repr of a client-supplied node for error messages, capped so
    a huge term is never echoed back to the client in full."""
    s = repr(raw)
    return s if len(s) <= limit else s[: limit - 3] + "..."


def _require_term(expr: dict, kind: str) -> None:
    """Raise InvalidFilterError unless expr's 'term' is a shape the
    predicate can use: a plain string, or a term dict (reference → named
    field; transform → include-all fallback via the col_map lookup).
    Anything else (missing term, int, list, …) is a wrong shape."""
    raw = expr.get("term")
    if isinstance(raw, (str, dict)):
        return
    raise InvalidFilterError(
        f"{kind!r} predicate has no usable 'term' (got {_truncate_repr(raw)})"
    )


def _require_scalar(val: Any, kind: str) -> None:
    """A predicate literal must be a JSON scalar. None (missing) and
    dict/list fall here; _sql_literal would otherwise str()-quote them
    into the SQL as junk. Non-finite floats (Infinity/-Infinity/NaN,
    which Python's JSON parser accepts although the JSON spec does not)
    are rejected too: repr() renders them as bare inf/nan, which SQLite
    reads as column names → OperationalError → a client fault would
    surface as a 500."""
    if not isinstance(val, (bool, int, float, str)):
        raise InvalidFilterError(
            f"{kind!r} predicate needs a scalar value, got {_truncate_repr(val)}"
        )
    if isinstance(val, float) and not math.isfinite(val):
        raise InvalidFilterError(
            f"{kind!r} predicate needs a finite numeric value, got {val!r}"
        )


def _extract_value(raw: Any) -> Any:
    """Return the primitive value from a value node (plain primitive or typed dict)."""
    if isinstance(raw, dict) and "value" in raw:
        return raw["value"]
    return raw


# Temporal types only, as exact-type (not isinstance) keys: pyiceberg's types
# are singletons, and exact dispatch avoids any future subclass surprises
# between e.g. TimestampType and TimestamptzType. Each entry is
# (wire label for error messages, str → integer converter).
# Adding a new temporal type later (e.g. timestamp_ns) is one entry here.
_TEMPORAL_CONVERTERS: dict[type, tuple[str, Any]] = {
    DateType: ("date", date_str_to_days),
    TimestampType: ("timestamp", timestamp_to_micros),
    TimestamptzType: ("timestamptz", timestamptz_to_micros),
}


def _normalize_literal(val: Any, iceberg_type: Any, field_name: str) -> Any:
    """Convert a temporal (date/timestamp/timestamptz) filter literal to the
    INTEGER the lo_/hi_ or part_ columns store (days / microseconds since
    epoch), so SQLite compares like with like.

    Already-numeric literals pass through unchanged — existing clients that
    send raw epoch values must keep working. String literals must be
    ISO-8601 in the shape the type requires: plain timestamp must have NO
    zone offset (an offset is rejected, matching pyiceberg's own
    timestamp_to_micros error), timestamptz must have one. pyiceberg's
    helpers raise bare ValueError, which must surface as a client fault
    (400), so every ValueError is wrapped in InvalidFilterError at the
    store boundary rather than leaking as a 500.

    Non-temporal types are returned as-is; a non-string non-numeric value
    on a temporal field is rejected.
    """
    converter = _TEMPORAL_CONVERTERS.get(type(iceberg_type))
    if converter is None:
        return val
    label, to_int = converter
    if isinstance(val, bool) or not isinstance(val, (int, float, str)):
        raise InvalidFilterError(
            f"{label} field {field_name!r} needs a numeric or ISO-8601 string value, "
            f"got {_truncate_repr(val)}"
        )
    if isinstance(val, (int, float)):
        return val
    try:
        return to_int(val)
    except ValueError as exc:
        raise InvalidFilterError(
            f"invalid {label} literal for {field_name!r}: {val!r} ({exc})"
        ) from exc


def _expr_to_sql(
    expr: Any,
    col_map: dict[str, str],
    non_overlapping: set[str] | None = None,
    table_quoted: str | None = None,
    part_map: dict[str, str] | None = None,
    null_bound_cols: set[str] | None = None,
    col_types: dict[str, Any] | None = None,
    part_types: dict[str, Any] | None = None,
) -> str | None:
    """Translate an Iceberg expression dict to a SQL fragment for file pruning.

    Returns a SQL string (safe: all values are inlined as literals after type
    checking) or None meaning 'include all files' (conservative fallback).

    col_map:         field_name → sanitised SQL column name prefix (numeric bounds)
    non_overlapping: set of safe column names with guaranteed non-overlapping bounds
    table_quoted:    double-quoted SQL table name, required when non_overlapping is set
    part_map:        field_name → safe SQL column name for identity-transform partitions
    null_bound_cols: safe column names with at least one file missing a bound —
                     only those get IS NULL guards; clean columns keep the
                     compact original SQL (guards benchmarked ~20% slower with
                     no benefit on clean tables). None (unknown) guards every
                     column — the conservative default for direct callers;
                     plan() always passes the per-table set computed at load
                     time.
    col_types:       field_name → Iceberg type, used to convert ISO-8601
                     string literals (date/timestamp/timestamptz) to the
                     INTEGER representation the SQL columns store. None →
                     literals are used as-is (direct callers / tests).
    part_types:      partition field name → Iceberg type, same purpose for
                     part_* columns.
    """
    if expr is True or expr == {"type": "true"} or expr == "true":
        return None  # no filter

    if expr is False or expr == {"type": "false"} or expr == "false":
        return "1=0"  # exclude all

    # The one place that defines "wrong shape" for any node, top-level or
    # nested. Valid-but-unsupported types (not, is-null, unknown strings)
    # still fall through to the include-all fallback below.
    if not isinstance(expr, dict):
        raise InvalidFilterError(
            f"expression node must be an object or boolean, got {_truncate_repr(expr)}"
        )
    t = expr.get("type")
    if not isinstance(t, str):
        raise InvalidFilterError("expression node has no string 'type'")

    if t in ("eq", "gt", "lt", "gt-eq", "lt-eq"):
        term = _extract_term(expr.get("term"))
        val  = _extract_value(expr.get("value"))
        _require_term(expr, t)
        _require_scalar(val, t)

        # Partition equality: exact match on a stored part_* column.
        if t == "eq" and part_map and term in part_map:
            pval = _normalize_literal(val, (part_types or {}).get(term), term) if part_types else val
            return f"(part_{part_map[term]} = {_sql_literal(pval)})"

        if term not in col_map:
            return None
        safe = col_map[term]
        lo = f"lo_{safe}"
        hi = f"hi_{safe}"
        v  = _sql_literal(_normalize_literal(val, (col_types or {}).get(term), term) if col_types else val)
        # Iceberg pruning semantics: a file without bounds for the column may
        # contain any value, so it must always be included — never silently
        # dropped by the range predicate. Guards are emitted only for
        # columns known to have missing bounds (null_bound_cols); clean
        # columns keep the compact original SQL — the IS NULL guards
        # benchmarked ~20% slower with no benefit on clean tables.
        needs_null_guards = null_bound_cols is None or safe in null_bound_cols
        if t == "eq":
            if non_overlapping and safe in non_overlapping and table_quoted:
                # Fast path (only qualified columns: every file fully
                # bounded, bounds non-overlapping — see
                # _fast_path_disqualify_reason). Qualified columns are fully
                # bounded by definition, so no NULL guards are needed here.
                return (
                    f"({lo} = (SELECT MAX({lo}) FROM {table_quoted} WHERE {lo} <= {v})"
                    f" AND {hi} >= {v})"
                )
            if needs_null_guards:
                return f"(({lo} IS NULL OR {lo} <= {v}) AND ({hi} IS NULL OR {hi} >= {v}))"
            return f"({lo} <= {v} AND {hi} >= {v})"
        if t == "gt":
            if needs_null_guards:
                return f"({hi} > {v} OR {hi} IS NULL)"
            return f"({hi} > {v})"
        if t == "gt-eq":
            if needs_null_guards:
                return f"({hi} >= {v} OR {hi} IS NULL)"
            return f"({hi} >= {v})"
        if t == "lt":
            if needs_null_guards:
                return f"({lo} < {v} OR {lo} IS NULL)"
            return f"({lo} < {v})"
        if t == "lt-eq":
            if needs_null_guards:
                return f"({lo} <= {v} OR {lo} IS NULL)"
            return f"({lo} <= {v})"

    if t == "in":
        term   = _extract_term(expr.get("term"))
        raw_values = expr.get("values")
        if not isinstance(raw_values, list):
            raise InvalidFilterError(
                f"'in' predicate 'values' must be a list, got {type(raw_values).__name__}"
            )
        _require_term(expr, "in")
        values = [_extract_value(v) for v in raw_values]
        for v in values:
            _require_scalar(v, "in")
        if not values:
            return None

        # Partition IN: single-column IN list.
        if part_map and term in part_map:
            safe = part_map[term]
            ptype = (part_types or {}).get(term)
            lit_vals = ", ".join(
                _sql_literal(_normalize_literal(v, ptype, term) if part_types else v)
                for v in values
            )
            return f"(part_{safe} IN ({lit_vals}))"

        if term not in col_map:
            return None
        safe = col_map[term]
        lo = f"lo_{safe}"
        hi = f"hi_{safe}"
        # Convert once per value, then build the SQL from the converted
        # values — every branch below uses v twice (lo side and hi side).
        ctype = (col_types or {}).get(term)
        norm_values = [_normalize_literal(v, ctype, term) if col_types else v for v in values]
        if non_overlapping and safe in non_overlapping and table_quoted:
            # Qualified columns are fully bounded by definition — no guards.
            parts = [
                f"({lo} = (SELECT MAX({lo}) FROM {table_quoted} WHERE {lo} <= {_sql_literal(nv)})"
                f" AND {hi} >= {_sql_literal(nv)})"
                for nv in norm_values
            ]
        elif null_bound_cols is not None and safe not in null_bound_cols:
            # Clean column: compact form without IS NULL guards.
            parts = [
                f"({lo} <= {_sql_literal(nv)} AND {hi} >= {_sql_literal(nv)})"
                for nv in norm_values
            ]
        else:
            # Column has (or may have) missing bounds: exact NULL semantics.
            parts = [
                f"(({lo} IS NULL OR {lo} <= {_sql_literal(nv)})"
                f" AND ({hi} IS NULL OR {hi} >= {_sql_literal(nv)}))"
                for nv in norm_values
            ]
        return "(" + " OR ".join(parts) + ")"

    if t == "and":
        left  = _expr_to_sql(expr.get("left"),  col_map, non_overlapping, table_quoted, part_map, null_bound_cols, col_types, part_types)
        right = _expr_to_sql(expr.get("right"), col_map, non_overlapping, table_quoted, part_map, null_bound_cols, col_types, part_types)
        if left is None and right is None:
            return None
        if left is None:
            return right
        if right is None:
            return left
        return f"({left} AND {right})"

    if t == "or":
        left  = _expr_to_sql(expr.get("left"),  col_map, non_overlapping, table_quoted, part_map, null_bound_cols, col_types, part_types)
        right = _expr_to_sql(expr.get("right"), col_map, non_overlapping, table_quoted, part_map, null_bound_cols, col_types, part_types)
        if left is None or right is None:
            return None  # either side is 'all files' → union is 'all files'
        return f"({left} OR {right})"

    # not, not-in, is-null, not-null: conservative — include all files
    return None


def _sql_literal(val: Any) -> str:
    """Render a value as a SQL literal safe for inlining in a WHERE clause."""
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return repr(val)
    # String: escape single quotes to prevent SQL injection.
    return "'" + str(val).replace("'", "''") + "'"


def _bounds_overlap(conn, table_quoted: str, lo: str, hi: str) -> bool:
    """Return True if any two fully-bounded files have overlapping (lo, hi)
    ranges for this column.

    Uses a LEAD() window function to compare each file's hi bound with the next
    file's lo bound (ordered by lo).  Stops at the first overlap found, so it is
    fast when data IS overlapping.  For non-overlapping data it performs a single
    sequential pass over all rows.

    Files with a missing bound are invisible to this check — they are judged
    separately by _fast_path_disqualify_reason.
    """
    sql = text(f"""
        SELECT COUNT(*) FROM (
            SELECT 1
            FROM (
                SELECT {hi} AS hi_val,
                       LEAD({lo}) OVER (ORDER BY {lo}) AS next_lo
                FROM {table_quoted}
                WHERE {lo} IS NOT NULL AND {hi} IS NOT NULL
            )
            WHERE next_lo IS NOT NULL AND hi_val >= next_lo
            LIMIT 1
        )
    """)
    return conn.execute(sql).scalar() > 0


def _fast_path_disqualify_reason(
    engine,
    table_key: str,
    safe_col: str,
    missing_bounds: tuple[int, int] | None = None,
) -> str | None:
    """Return None if the column qualifies for the non-overlapping fast path,
    or a human-readable reason string explaining why it does not.

    Qualification is strict: the files' ranges must be mutually
    non-overlapping AND every file must carry both bounds. Any missing
    bound disqualifies the column. NULL-tolerant variants of the fast-path
    SQL benchmarked no faster than the standard range scan, so a column
    with missing bounds is simply served by the standard path (which
    handles NULL bounds exactly via its NULL guards).

    missing_bounds: optional precomputed (n_no_lo, n_no_hi) counts for this
    column — load_table computes them for every indexed column in one
    single-pass SUM(col IS NULL) query (shared with the ingest logging),
    avoiding an extra full-table COUNT per candidate column. When omitted
    (direct/test callers), the counts are computed here.
    """
    lo = f"lo_{safe_col}"
    hi = f"hi_{safe_col}"
    qt = _quote_table(table_key)
    if missing_bounds is not None:
        n_no_lo, n_no_hi = missing_bounds
    else:
        with engine.connect() as conn:
            n_no_lo = conn.execute(text(
                f"SELECT COUNT(*) FROM {qt} WHERE {lo} IS NULL"
            )).scalar()
            n_no_hi = conn.execute(text(
                f"SELECT COUNT(*) FROM {qt} WHERE {hi} IS NULL"
            )).scalar()
    if n_no_lo:
        return f"{n_no_lo} file(s) have no lower bound"
    if n_no_hi:
        return f"{n_no_hi} file(s) have no upper bound"

    with engine.connect() as conn:
        if _bounds_overlap(conn, qt, lo, hi):
            return "bounds overlap"

    return None


def _count_missing_bounds(
    conn,
    table_key: str,
    safe_cols: list[str],
) -> dict[str, tuple[int, int]]:
    """Count files missing lower/upper bounds for every indexed column in
    ONE pass: SELECT SUM(lo_a IS NULL), SUM(hi_a IS NULL), ... — instead of
    two full-table COUNTs per column (up to 18 scans on the 400k-file
    table). SUM(col IS NULL) is also more portable than COUNT(*) FILTER,
    which needs SQLite 3.30 or later.

    Returns safe_col → (n_no_lo, n_no_hi).
    """
    if not safe_cols:
        return {}
    exprs = []
    for safe in safe_cols:
        exprs.append(f"SUM(lo_{safe} IS NULL)")
        exprs.append(f"SUM(hi_{safe} IS NULL)")
    row = conn.execute(text(
        f"SELECT {', '.join(exprs)} FROM {_quote_table(table_key)}"
    )).first()
    return {
        safe: (row[2 * i] or 0, row[2 * i + 1] or 0)
        for i, safe in enumerate(safe_cols)
    }


# ---------------------------------------------------------------------------
# Persisted non-overlapping-columns metadata
# ---------------------------------------------------------------------------

_NON_OVERLAPPING_META_TABLE = "_icepeek_non_overlapping"


def _ensure_non_overlapping_meta_table(engine) -> None:
    """Create the shared non-overlapping-columns meta table if it doesn't exist.

    One physical table per catalog database, shared across every Iceberg
    table in that catalog (rows are keyed by table_key).
    """
    with engine.begin() as conn:
        conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS {_NON_OVERLAPPING_META_TABLE} (
                table_key   TEXT NOT NULL,
                column_name TEXT NOT NULL,
                PRIMARY KEY (table_key, column_name)
            )
        """))


def _persist_non_overlapping(engine, table_key: str, columns: set[str]) -> None:
    """Replace the persisted confirmed-non-overlapping columns for one table."""
    with engine.begin() as conn:
        conn.execute(
            text(f"DELETE FROM {_NON_OVERLAPPING_META_TABLE} WHERE table_key = :table_key"),
            {"table_key": table_key},
        )
        if columns:
            conn.execute(
                text(
                    f"INSERT INTO {_NON_OVERLAPPING_META_TABLE} (table_key, column_name) "
                    "VALUES (:table_key, :column_name)"
                ),
                [{"table_key": table_key, "column_name": c} for c in columns],
            )


def _read_non_overlapping(engine, table_key: str) -> set[str]:
    """Return the persisted confirmed-non-overlapping columns for one table."""
    with engine.connect() as conn:
        result = conn.execute(
            text(f"SELECT column_name FROM {_NON_OVERLAPPING_META_TABLE} WHERE table_key = :table_key"),
            {"table_key": table_key},
        )
        return {row[0] for row in result}


# ---------------------------------------------------------------------------
# Persisted table versions (for hot-reload change detection)
# ---------------------------------------------------------------------------

_TABLE_VERSIONS_META_TABLE = "_icepeek_table_versions"


def _ensure_table_versions_meta_table(engine) -> None:
    """Create the shared table-versions meta table if it doesn't exist.

    One physical table per catalog database, shared across every Iceberg
    table in that catalog (rows are keyed by table_key). Records the
    metadata_location that was actually ingested into the SQL tables, so a
    hot-reload pass can tell whether a re-scan of Iceberg metadata found
    something newer than what's currently loaded.
    """
    with engine.begin() as conn:
        conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS {_TABLE_VERSIONS_META_TABLE} (
                table_key          TEXT NOT NULL PRIMARY KEY,
                metadata_location  TEXT NOT NULL
            )
        """))


def _persist_table_version(engine, table_key: str, metadata_location: str) -> None:
    """Record the metadata_location that was just ingested for one table."""
    with engine.begin() as conn:
        conn.execute(
            text(f"""
                INSERT INTO {_TABLE_VERSIONS_META_TABLE} (table_key, metadata_location)
                VALUES (:table_key, :metadata_location)
                ON CONFLICT(table_key) DO UPDATE SET metadata_location = excluded.metadata_location
            """),
            {"table_key": table_key, "metadata_location": metadata_location},
        )


def _read_table_versions(engine) -> dict[str, str]:
    """Return every persisted table_key -> metadata_location pair for this
    catalog's database in one query (callers need the whole map at once for
    diffing against a fresh scan, not a single table_key)."""
    with engine.connect() as conn:
        result = conn.execute(text(f"SELECT table_key, metadata_location FROM {_TABLE_VERSIONS_META_TABLE}"))
        return {row[0]: row[1] for row in result}


# ---------------------------------------------------------------------------
# Manifest reader
# ---------------------------------------------------------------------------

def _resolve_path(stored: str, metadata_dir: Path) -> str:
    """Return a readable URI for a path stored in Iceberg metadata.

    If the stored path points to a file that exists as-is, return it unchanged.
    Otherwise fall back to looking for the filename in metadata_dir — this
    handles metadata that was generated on a different machine where the base
    path differs from the local copy.
    """
    # Normalise to a plain filesystem path for the existence check.
    plain = stored.removeprefix("file://").removeprefix("file:/")
    if Path(plain).exists():
        return stored if stored.startswith(("file://", "s3://", "gs://", "abfs://")) else "file://" + plain

    # Fall back to same filename in the local metadata directory.
    local = metadata_dir / Path(plain).name
    if local.exists():
        return "file://" + str(local)

    # Give up — return the original and let the caller surface the error.
    return stored if stored.startswith(("file://", "s3://", "gs://", "abfs://")) else "file://" + plain


def _read_manifest_entries(manifest_list_path: str, metadata_dir: Path, io: PyArrowFileIO) -> list[Any]:
    """Read all manifest entries from a snapshot's manifest list."""
    entries = []
    ml_uri = _resolve_path(manifest_list_path, metadata_dir)
    with AvroFile(io.new_input(ml_uri)) as ml:
        for record in ml:
            mf_uri = _resolve_path(record[0], metadata_dir)
            with AvroFile(io.new_input(mf_uri)) as mf:
                for entry in mf:
                    entries.append(entry)
    return entries


# ---------------------------------------------------------------------------
# ManifestStore
# ---------------------------------------------------------------------------

class ManifestStore:
    def __init__(self, url: str, path_mappings: list[tuple[str, str]] | None = None) -> None:
        if url in ("sqlite:///:memory:", "sqlite://"):
            engine = create_engine(
                url,
                connect_args={"check_same_thread": False},
                poolclass=StaticPool,
            )
        else:
            engine = create_engine(url, connect_args={"check_same_thread": False})
        self._engine = engine
        self._meta   = MetaData()
        self._io     = PyArrowFileIO()
        # col_map per table_key: field_name → sanitised col name (numeric bound fields)
        self._col_maps: dict[str, dict[str, str]] = {}
        # non_overlapping per table_key: set of safe col names with non-overlapping bounds
        self._non_overlapping: dict[str, set[str]] = {}
        # null-bound col names per table_key: safe cols with at least one file
        # missing a bound — _expr_to_sql emits IS NULL guards only for these;
        # clean columns keep the compact original SQL (~20% faster).
        self._null_bounds: dict[str, set[str]] = {}
        # part_map per table_key: partition field name → safe col name (part_* columns)
        self._part_maps: dict[str, dict[str, str]] = {}
        # Iceberg type per filterable field per table_key: field_name →
        # IcebergType. Temporal types only (date/timestamp/timestamptz) —
        # those are the only ones whose filter literals need conversion:
        # they arrive on the wire as ISO-8601 strings, but the lo_/hi_
        # columns store INTEGER days-since-epoch / microseconds-since-
        # epoch, and SQLite compares across storage classes (INTEGER vs
        # TEXT) by type order, never by value, so an unconverted string
        # would silently match zero files. Like the maps above, this is
        # pure Python state rebuilt on every load_table call, including
        # the reload=False skip path.
        self._col_types: dict[str, dict[str, Any]] = {}
        # Iceberg type per identity partition field per table_key: same
        # purpose, for part_* columns.
        self._part_type_maps: dict[str, dict[str, Any]] = {}
        # ordered list of (origin_prefix, replacement_prefix) applied at ingest time
        self._path_mappings: list[tuple[str, str]] = path_mappings or []
        _ensure_non_overlapping_meta_table(self._engine)
        _ensure_table_versions_meta_table(self._engine)

    def _remap_path(self, path: str) -> str:
        """Replace the first matching origin prefix with its replacement."""
        for origin, replacement in self._path_mappings:
            if path.startswith(origin):
                return replacement + path[len(origin):]
        return path

    # ------------------------------------------------------------------ #
    # Loading                                                              #
    # ------------------------------------------------------------------ #

    def load_table(
        self,
        table_key: str,
        metadata_dict: dict,
        metadata_location: str = "",
        indexed_columns: list[str] | None = None,
        non_overlapping_candidates: set[str] | None = None,
        reload: bool = True,
    ) -> None:
        """Read the table's manifest files and populate the SQL table.

        table_key         : unique identifier string (e.g. "hats__HatsSource")
        metadata_dict     : parsed metadata.json dict (as stored in TableMeta.metadata)
        metadata_location : file:// URI of the metadata JSON (used to resolve relative
                            or remote manifest paths to local copies)
        reload            : if False, skip re-ingesting Avro data and reuse whatever
                            is already in the physical SQL table — schema parsing
                            and the non-overlapping-columns lookup still run either
                            way, since neither persists across process restarts
                            except the latter's confirmed result (see below).
        """

        # Find current snapshot's manifest-list path
        current_id = metadata_dict.get("current-snapshot-id")
        manifest_list_path: str | None = None
        for snap in metadata_dict.get("snapshots", []):
            if snap.get("snapshot-id") == current_id:
                manifest_list_path = snap.get("manifest-list")
                break

        if not manifest_list_path:
            logger.warning("No current snapshot for %s — skipping manifest preload", table_key)
            return

        # Derive the local metadata directory for path remapping.
        meta_plain = metadata_location.removeprefix("file://").removeprefix("file:/")
        metadata_dir = Path(meta_plain).parent if meta_plain else Path()

        # Parse schema to find numeric fields with meaningful range bounds
        try:
            from pyiceberg.table.metadata import TableMetadataV1, TableMetadataV2, TableMetadataV3
            _parsers = {1: TableMetadataV1, 2: TableMetadataV2, 3: TableMetadataV3}
            version = metadata_dict.get("format-version", 2)
            parser = _parsers.get(version, TableMetadataV2)
            iceberg_meta = parser.model_validate(metadata_dict)
            iceberg_schema = iceberg_meta.schema()
        except Exception as exc:
            logger.warning("Cannot parse schema for %s: %s — skipping preload", table_key, exc)
            return

        # Build schema info for numeric bound columns. This always runs, reload
        # or not: col_map/part_map are pure Python state that never persists
        # across process restarts, so they must be rebuilt every time.
        bound_fields: list[tuple[int, str, Any, str, str]] = []
        for fld in iceberg_schema.fields:
            sql_type, fmt = _sql_type_for(fld.field_type)
            if sql_type is not None:
                safe_name = _safe_col_name(fld.name)
                bound_fields.append((fld.field_id, fld.name, sql_type, fmt, safe_name))

        col_map = {name: safe for (_, name, _, _, safe) in bound_fields}
        self._col_maps[table_key] = col_map
        # Temporal field types for filter-literal normalization — temporal
        # fields only: non-temporal types need no conversion (see
        # _normalize_literal). Pure Python state rebuilt on every load,
        # like the maps above, so a restarted file-mode server still has
        # it (a prerequisite of the reload=False skip path below).
        self._col_types[table_key] = {
            fld.name: fld.field_type
            for fld in iceberg_schema.fields
            if type(fld.field_type) in _TEMPORAL_CONVERTERS
        }

        # Build partition field info for identity-transform partitions.
        # part_fields: list of (field_name, sql_type, safe_col_name)
        from pyiceberg.transforms import IdentityTransform
        part_fields: list[tuple[str, Any, str]] = []
        spec = iceberg_meta.spec()
        spec_id = spec.spec_id
        part_types: dict[str, Any] = {}
        for pf in spec.fields:
            if not isinstance(pf.transform, IdentityTransform):
                continue
            try:
                src = iceberg_schema.find_field(pf.source_id)
            except Exception:
                continue
            safe = _safe_col_name(pf.name)
            part_fields.append((pf.name, _part_sql_type(src.field_type), safe))
            part_types[pf.name] = src.field_type
            logger.debug("%s: partition field %s (identity, source=%s)", table_key, pf.name, pf.source_id)

        self._part_maps[table_key] = {name: safe for (name, _, safe) in part_fields}
        self._part_type_maps[table_key] = part_types

        if not reload and self._has_physical_table(table_key):
            self._non_overlapping[table_key] = _read_non_overlapping(self._engine, table_key)
            self._recompute_null_bounds(table_key, bound_fields)
            logger.info("%s: skipping reload — using existing persisted data", table_key)
            return
        if not reload:
            # No physical table in this database (e.g. a persistent .db from
            # an older run that never ingested this table): fall through to a
            # normal ingest rather than crashing the catalog —
            # _recompute_null_bounds would raise OperationalError on the
            # missing table, and the catalog's ingest loop has no per-table
            # try/except, so one missing table would take the whole catalog
            # down ("failed to load — skipping") instead of just this table.
            logger.info(
                "%s: no existing physical table in this database — ingesting from scratch",
                table_key,
            )

        logger.info("%s: reloading from %s", table_key, metadata_location or "<unknown location>")
        self._non_overlapping[table_key] = set()  # populated after ingest below

        # Create SQL table (indexes are added after bulk insert for speed).
        # Explicitly drop-then-create rather than MetaData.create_all(), whose
        # default checkfirst=True would leave a pre-existing physical table
        # (with stale rows, e.g. from a prior process run against a
        # persistent store.mode: file database) in place and cause the bulk
        # insert below to collide on the file_path primary key.
        sql_table = self._make_sql_table(table_key, bound_fields, part_fields)
        sql_table.drop(self._engine, checkfirst=True)
        sql_table.create(self._engine)

        # Read manifest entries
        logger.info("Preloading manifests for %s …", table_key)
        try:
            entries = _read_manifest_entries(manifest_list_path, metadata_dir, self._io)
        except Exception as exc:
            # Roll back all partial load state so the table stays invisible:
            # has_table() only checks col_map, so a populated col_map with
            # an empty physical table would serve silently-wrong plans
            # (zero files) instead of a 404 — review item #2.
            logger.warning("Failed to read manifests for %s: %s — dropping partial load", table_key, exc)
            self._unload_table(table_key, sql_table)
            return

        rows = []
        remapped = 0
        for entry in entries:
            status = entry[0]  # 0=existing, 1=added, 2=deleted
            if status == 2:    # skip deleted entries
                continue
            df = entry[4]      # data_file record
            row, was_remapped = self._entry_to_row(df, bound_fields, part_fields, spec_id)
            rows.append(row)
            if was_remapped:
                remapped += 1

        with self._engine.begin() as conn:
            if rows:
                conn.execute(sql_table.insert(), rows)

        # Missing-bound accounting, shared by the ingest log, the NULL-guard
        # set, and fast-path qualification: one single-pass SUM(col IS NULL)
        # query covers every indexed column (instead of up to two
        # full-table COUNTs per column).
        safe_cols = [safe for (_, _, _, _, safe) in bound_fields]
        with self._engine.connect() as conn:
            missing = _count_missing_bounds(conn, table_key, safe_cols)
        self._null_bounds[table_key] = {
            safe for safe, (n_lo, n_hi) in missing.items() if n_lo or n_hi
        }

        # One summary line per table listing affected columns (not one info
        # line per column): files without bounds are always included in
        # plans (Iceberg semantics: no bounds ⇒ no knowledge ⇒ keep), but
        # worth surfacing since they also disable the fast path for the
        # column.
        summary = []
        for _, name, _, _, safe in bound_fields:
            n_lo, n_hi = missing[safe]
            if n_lo and n_hi:
                # lo and hi counts can be different files — keep them separate.
                summary.append(f"{name} (lower missing in {n_lo}, upper missing in {n_hi} of {len(rows)})")
            elif n_lo:
                summary.append(f"{name} (lower missing in {n_lo} of {len(rows)})")
            elif n_hi:
                summary.append(f"{name} (upper missing in {n_hi} of {len(rows)})")
        if summary:
            logger.info(
                "%s: missing bounds (of %d files): %s",
                table_key, len(rows), "; ".join(summary),
            )

        # Build indexes after bulk insert — much faster than inserting with indexes live.
        self._create_indexes(table_key, sql_table, bound_fields, indexed_columns, part_fields)

        # Auto-detect non-overlapping columns: check each candidate that exists in
        # this table's schema.  Confirmed columns get the fast MAX-subquery path.
        if non_overlapping_candidates and rows:
            for _, name, _, _, safe in bound_fields:
                if name not in non_overlapping_candidates:
                    continue
                # Reuse the single-pass counts computed above — no extra
                # full-table COUNTs per candidate column.
                reason = _fast_path_disqualify_reason(
                    self._engine, table_key, safe, missing[safe]
                )
                if reason is not None:
                    # Info, not debug: the reason explains why this table
                    # loses its O(log N) path for the column.
                    logger.info(
                        "%s: %s — using standard range scan (%s)",
                        table_key, name, reason,
                    )
                else:
                    self._non_overlapping[table_key].add(safe)
                    logger.info("%s: %s bounds confirmed non-overlapping — O(log N) eq queries enabled", table_key, name)

        _persist_non_overlapping(self._engine, table_key, self._non_overlapping[table_key])
        _persist_table_version(self._engine, table_key, metadata_location)

        if remapped:
            logger.info("Preloaded %d file entries for %s (%d path(s) remapped)", len(rows), table_key, remapped)
        else:
            logger.info("Preloaded %d file entries for %s", len(rows), table_key)

    def table_versions(self) -> dict[str, str]:
        """Return every persisted table_key -> metadata_location pair for
        this catalog's database — the source of truth a hot-reload pass
        diffs a fresh Iceberg metadata scan against."""
        return _read_table_versions(self._engine)

    def has_table(self, table_key: str) -> bool:
        """Whether this store actually has a queryable physical SQL table for
        table_key. col_map is populated as soon as load_table's schema
        parsing succeeds, before any ingest happens, so this reflects
        whether plan() has something to query rather than whether ingest
        fully completed. Callers must check this before plan(): a table_key
        present in the catalog's metadata is not guaranteed to have a
        physical SQL table yet (e.g. a table with no current snapshot never
        reaches schema parsing)."""
        return table_key in self._col_maps

    # ------------------------------------------------------------------ #
    # Querying                                                             #
    # ------------------------------------------------------------------ #

    def plan(self, table_key: str, filter_expr: Any) -> list[str]:
        """Return list of data_file_json strings for files that match the filter.

        filter_expr: the parsed JSON value of the 'filter' field from PlanTableScanRequest,
                     or None for 'return all files'.
        """
        col_map         = self._col_maps.get(table_key, {})
        non_overlapping = self._non_overlapping.get(table_key)
        table_quoted    = _quote_table(table_key)
        part_map        = self._part_maps.get(table_key)
        # None (unknown) is conservative: _expr_to_sql guards every column.
        # A missing entry must never mean "no gaps known" — that would
        # silently drop NULL-bound files again.
        null_bound_cols = self._null_bounds.get(table_key)
        col_types = self._col_types.get(table_key)
        part_types = self._part_type_maps.get(table_key)
        where_sql = (
            _expr_to_sql(
                filter_expr, col_map, non_overlapping, table_quoted, part_map,
                null_bound_cols, col_types, part_types,
            )
            if filter_expr is not None
            else None
        )

        sql = "SELECT data_file_json FROM " + table_quoted
        if where_sql:
            sql += " WHERE " + where_sql

        with self._engine.connect() as conn:
            result = conn.execute(text(sql))
            return [row[0] for row in result]

    # ------------------------------------------------------------------ #
    # Internals                                                            #
    # ------------------------------------------------------------------ #

    def _has_physical_table(self, table_key: str) -> bool:
        """Whether this catalog database actually contains the physical SQL
        table for table_key. On reload=False (hot reload against a
        persistent store.mode: file database) the table may be absent —
        e.g. an older .db that never ingested it — in which case the
        caller must fall through to a normal ingest instead of querying a
        non-existent table (OperationalError). Uses SQLAlchemy's inspector
        rather than a sqlite_master query so the store stays portable to
        other engines."""
        from sqlalchemy import inspect
        return inspect(self._engine).has_table(table_key)

    def _unload_table(self, table_key: str, sql_table: Table) -> None:
        """Remove every trace of a table whose load failed partway: the
        per-table Python state maps, the persisted meta rows, and the
        physical SQL table. This is what keeps a failed ingest from
        leaving a 'phantom' table that answers plans with zero files
        instead of a 404 — has_table() only checks col_map, so col_map
        must go. Both persisted rows (versions, non-overlapping) are
        unreachable for an unloaded table today and a successful re-ingest
        replaces them anyway — deleting them anyway makes the function
        self-contained even if the database is ever reused."""
        self._col_maps.pop(table_key, None)
        self._col_types.pop(table_key, None)
        self._non_overlapping.pop(table_key, None)
        self._null_bounds.pop(table_key, None)
        self._part_maps.pop(table_key, None)
        self._part_type_maps.pop(table_key, None)
        with self._engine.begin() as conn:
            conn.execute(
                text(f"DELETE FROM {_TABLE_VERSIONS_META_TABLE} WHERE table_key = :table_key"),
                {"table_key": table_key},
            )
            conn.execute(
                text(f"DELETE FROM {_NON_OVERLAPPING_META_TABLE} WHERE table_key = :table_key"),
                {"table_key": table_key},
            )
        sql_table.drop(self._engine, checkfirst=True)

    def _recompute_null_bounds(self, table_key: str, bound_fields) -> None:
        """Recompute the null-bounds set for a physical table that was not
        re-ingested (reload=False): the set is pure Python state that does
        not persist across restarts, and the persisted non-overlapping set
        may be stale (e.g. written by an older version or a different
        dataset), so guard emission must not trust it."""
        safe_cols = [safe for (_, _, _, _, safe) in bound_fields]
        with self._engine.connect() as conn:
            missing = _count_missing_bounds(conn, table_key, safe_cols)
        self._null_bounds[table_key] = {
            safe for safe, (n_lo, n_hi) in missing.items() if n_lo or n_hi
        }
        # Safety net: a column persisted as non-overlapping but actually
        # missing bounds must not take the fast path (it would silently
        # drop the NULL-bound files). _read_non_overlapping only ever
        # contains columns this store confirmed, but re-check anyway in
        # case the meta table was written by an older code path.
        stale = {
            safe for safe in self._non_overlapping.get(table_key, set())
            if any(missing.get(safe, (0, 0)))
        }
        for safe in stale:
            self._non_overlapping[table_key].discard(safe)
            logger.warning(
                "%s: persisted non-overlapping column %s has missing bounds — dropping it from the fast path",
                table_key, safe,
            )

    def _create_indexes(
        self,
        table_key: str,
        sql_table: Table,
        bound_fields,
        indexed_columns: list[str] | None,
        part_fields=(),
    ) -> None:
        """Create indexes after bulk insert.

        Numeric bound fields: composite (lo, hi) index per selected field.
          indexed_columns=None  → index all (default)
          indexed_columns=[]    → no bound indexes
          indexed_columns=[…]   → only the named fields

        Partition fields: single-column index on part_<name> (always created —
          partition filters are always exact equality, always selective).
        """
        with self._engine.begin() as conn:
            if indexed_columns is None or len(indexed_columns) > 0:
                for _, name, _, _, safe in bound_fields:
                    if indexed_columns is not None and name not in indexed_columns:
                        continue
                    idx = Index(
                        f"idx_{table_key[:40]}_{safe}",
                        sql_table.c[f"lo_{safe}"],
                        sql_table.c[f"hi_{safe}"],
                    )
                    try:
                        idx.create(conn)
                    except Exception as exc:
                        logger.debug("Could not create bound index for %s.%s: %s", table_key, safe, exc)

            for name, _, safe in part_fields:
                idx = Index(f"pidx_{table_key[:40]}_{safe}", sql_table.c[f"part_{safe}"])
                try:
                    idx.create(conn)
                except Exception as exc:
                    logger.debug("Could not create partition index for %s.%s: %s", table_key, name, exc)

    def _make_sql_table(self, table_key: str, bound_fields, part_fields=()) -> Table:
        cols = [
            Column("file_path",          Text,       primary_key=True),
            Column("record_count",       BigInteger),
            Column("file_size_in_bytes", BigInteger),
            Column("spec_id",            Integer,    default=0),
            Column("data_file_json",     Text),
        ]
        for _, _, sql_type, _, safe_name in bound_fields:
            cols.append(Column(f"lo_{safe_name}", sql_type, nullable=True))
            cols.append(Column(f"hi_{safe_name}", sql_type, nullable=True))
        for _, sql_type, safe_name in part_fields:
            cols.append(Column(f"part_{safe_name}", sql_type, nullable=True))

        if table_key in self._meta.tables:
            self._meta.remove(self._meta.tables[table_key])

        return Table(table_key, self._meta, *cols)

    def _entry_to_row(self, df, bound_fields, part_fields=(), spec_id=0) -> tuple[dict, bool]:
        # df positional layout (Iceberg manifest DataFile schema):
        #   0:content  1:file_path  2:file_format  3:partition
        #   4:record_count  5:file_size_in_bytes
        #   6:column_sizes  7:value_counts  8:null_value_counts  9:nan_value_counts
        #   10:lower_bounds  11:upper_bounds  12:key_metadata
        #   13:split_offsets  14:equality_ids  15:sort_order_id
        raw_path = df[1]
        file_path = self._remap_path(raw_path)
        was_remapped = file_path != raw_path
        record_count = df[4]
        file_size = df[5]
        raw_lower = df[10] or {}
        raw_upper = df[11] or {}

        # Decode numeric bounds
        lo_vals: dict[str, Any] = {}
        hi_vals: dict[str, Any] = {}
        for fid, name, _, fmt, safe in bound_fields:
            lo_vals[f"lo_{safe}"] = _decode_bound(fmt, raw_lower[fid]) if fid in raw_lower else None
            hi_vals[f"hi_{safe}"] = _decode_bound(fmt, raw_upper[fid]) if fid in raw_upper else None

        # Extract identity-transform partition values from df[3].
        # The partition record is positionally aligned with the partition spec fields.
        # REST spec requires a positional list (not a dict) — PyIceberg rebuilds
        # Record(*partition_list) on the client side to reconstruct partition values.
        part_vals: dict[str, Any] = {}
        partition_list: list[Any] = []
        part_rec = df[3]
        for i, (name, _, safe) in enumerate(part_fields):
            try:
                val = part_rec[i]
            except (IndexError, TypeError, AttributeError):
                val = None
            part_vals[f"part_{safe}"] = val
            partition_list.append(val)

        split_offsets = df[13]

        # Bounds omitted from JSON (stored in lo_*/hi_* columns); partition values
        # included so clients receive correct metadata even for virtual columns.
        data_file = {
            "spec-id": spec_id,
            "partition": partition_list,
            "content": "data",
            "file-path": file_path,
            "file-format": "PARQUET",
            "file-size-in-bytes": file_size,
            "record-count": record_count,
            "split-offsets": list(split_offsets) if split_offsets else None,
        }

        row = {
            "file_path": file_path,
            "record_count": record_count,
            "file_size_in_bytes": file_size,
            "spec_id": spec_id,
            "data_file_json": json.dumps(data_file),
            **lo_vals,
            **hi_vals,
            **part_vals,
        }
        return row, was_remapped


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _safe_col_name(field_name: str) -> str:
    """Sanitise an Iceberg field name to a safe SQL column name fragment."""
    return "".join(c if c.isalnum() else "_" for c in field_name).strip("_")


def _quote_table(name: str) -> str:
    """Double-quote a table name so it's safe as a SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def table_key(table_name: str) -> str:
    return table_name
