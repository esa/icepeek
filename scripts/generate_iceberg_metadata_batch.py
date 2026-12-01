#!/usr/bin/env python3
# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Batch-generate Iceberg v2 metadata for multiple Parquet datasets from a YAML config,
driving generate_iceberg_metadata.py's generate() once per table.

Each table's metadata is written to <output_root>/<table_name>/metadata/, i.e. one
subfolder per table directly under a shared output root — matching the layout
icepeek's own autoload expects (a table's name is the leaf directory that contains
its metadata/ folder; see the "Namespace derivation" section of the project's
CLAUDE.md).

YAML schema:

    input_root: /data/repository            # optional; relative table paths resolve
                                            # against this (omit to resolve against cwd,
                                            # matching generate_iceberg_metadata.py itself)
    output_root: /data/iceberg              # required; each table's metadata goes to
                                            # <output_root>/<name>/metadata/
    overwrite: false                        # optional; default for every table (a --overwrite
                                            # command-line flag takes precedence if given)

    defaults:                               # optional; per-table entries below override these
      sort_by: "source_id"                  # same syntax as generate_iceberg_metadata.py's
      partition_by: "region"                # --sort-by / --partition-by (comma-separated
                                            # string), or a YAML list of the same items

    tables:
      - path: TableA                        # required; relative to input_root unless absolute
                                            # name defaults to the last path component ("TableA")

      - path: some/folder/TableB
        name: MyTable                       # optional override of the derived name
        sort_by: "source_id"                # overrides defaults.sort_by for this table
        partition_by: null                  # explicitly disables partitioning for this table,
                                            # even though defaults.partition_by is set above
                                            # (a key present but null/false always means
                                            # "disabled", never "inherit the default")

A table entry's `sort_by`/`partition_by` is only inherited from `defaults` when the key
is absent entirely; if present (even as `null`/`false`), it always wins, disabling that
option for this table regardless of what `defaults` says.

By default, a failure generating one table (bad column name, dataset not found, etc.)
is logged and does not stop the rest of the batch — matching icepeek's own philosophy
of isolating a broken catalog/table rather than crashing the whole process. 
Pass --stop-on-error to abort the whole batch on the first failure instead. Either way, 
the process exits non-zero if any table failed, after printing a summary of successes 
and failures.

Usage:
    python generate_iceberg_metadata_batch.py <config.yaml> [--overwrite] [--stop-on-error]
"""

import argparse
import importlib.util
import logging
import shutil
import sys
from pathlib import Path

import yaml

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)


def _load_sibling_module():
    """Import generate_iceberg_metadata.py from this same directory, regardless of cwd."""
    module_path = Path(__file__).resolve().parent / "generate_iceberg_metadata.py"
    spec = importlib.util.spec_from_file_location("generate_iceberg_metadata", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gim = _load_sibling_module()

_UNSET = object()


class ConfigError(SystemExit):
    """Raised for problems in the YAML config itself (as opposed to a single table's
    generation failing) — always fatal, since it likely affects every table."""


def _as_column_spec_string(value, context: str) -> str | None:
    """Normalise a sort_by/partition_by YAML value to generate_iceberg_metadata.py's
    comma-separated CLI string form, or None if it's absent/null/false (disabled).

    Accepts either that same comma-separated string, or a YAML list of column
    specs (each "name" or "name:asc"/"name:desc" for sort_by).
    """
    if value is None or value is False:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return ",".join(str(item).strip() for item in value if str(item).strip())
    raise ConfigError(f"{context}: expected a string or list, got {type(value).__name__}: {value!r}")


class TableJob:
    def __init__(self, dataset_path: Path, output_path: Path, table_name: str,
                 sort_by, partition_by, overwrite: bool):
        self.dataset_path = dataset_path
        self.output_path = output_path
        self.table_name = table_name
        self.sort_by = sort_by
        self.partition_by = partition_by
        self.overwrite = overwrite


def _resolve_table_job(entry: dict, input_root: Path | None, output_root: Path,
                        defaults: dict, default_overwrite: bool) -> TableJob:
    if not isinstance(entry, dict) or "path" not in entry:
        raise ConfigError(f"Each item in 'tables' must be a mapping with a 'path' key, got: {entry!r}")

    raw_path = Path(str(entry["path"]))
    dataset_path = (input_root / raw_path if input_root else raw_path).resolve()
    table_name = str(entry["name"]).strip() if entry.get("name") else raw_path.name
    if not table_name:
        raise ConfigError(f"Could not derive a table name from path: {entry['path']!r}")

    sort_by_spec = _as_column_spec_string(
        entry.get("sort_by", defaults.get("sort_by")), f"tables[{raw_path}].sort_by"
    )
    partition_by_spec = _as_column_spec_string(
        entry.get("partition_by", defaults.get("partition_by")), f"tables[{raw_path}].partition_by"
    )

    return TableJob(
        dataset_path=dataset_path,
        output_path=(output_root / table_name).resolve(),
        table_name=table_name,
        sort_by=gim.parse_sort_by(sort_by_spec) if sort_by_spec else None,
        partition_by=[c.strip() for c in partition_by_spec.split(",") if c.strip()] if partition_by_spec else None,
        overwrite=bool(entry.get("overwrite", default_overwrite)),
    )


def load_jobs(config_path: Path, overwrite_override: bool | None) -> list[TableJob]:
    with open(config_path) as f:
        config = yaml.safe_load(f) or {}

    if "output_root" not in config:
        raise ConfigError("Config is missing required key 'output_root'")
    tables = config.get("tables")
    if not isinstance(tables, list) or not tables:
        raise ConfigError("Config must have a non-empty 'tables' list")

    input_root = Path(config["input_root"]).resolve() if config.get("input_root") else None
    output_root = Path(config["output_root"]).resolve()
    defaults = config.get("defaults") or {}
    default_overwrite = bool(config.get("overwrite", False)) if overwrite_override is None else overwrite_override

    return [
        _resolve_table_job(entry, input_root, output_root, defaults, default_overwrite)
        for entry in tables
    ]


def run_job(job: TableJob) -> None:
    if not job.dataset_path.is_dir():
        raise SystemExit(f"Dataset path does not exist or is not a directory: {job.dataset_path}")

    metadata_dir = job.output_path / "metadata"
    if metadata_dir.exists():
        if job.overwrite:
            shutil.rmtree(metadata_dir)
            logger.info("%s: removed existing metadata directory", job.table_name)
        else:
            raise SystemExit(f"{metadata_dir} already exists. Use --overwrite to replace it.")

    logger.info("%s: dataset=%s output=%s", job.table_name, job.dataset_path, job.output_path)
    gim.generate(
        job.dataset_path, job.output_path, job.table_name,
        sort_by=job.sort_by,
        partition_by=job.partition_by,
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Batch-generate Iceberg v2 metadata for multiple tables from a YAML config.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("config_path", type=Path, help="Path to the YAML batch config")
    parser.add_argument("--overwrite", action="store_true", default=None,
                        help="Force-overwrite every table's existing metadata, regardless of "
                             "the config's own 'overwrite' setting")
    parser.add_argument("--stop-on-error", action="store_true",
                        help="Abort the whole batch on the first table that fails, instead of "
                             "logging it and continuing with the rest (the default)")
    args = parser.parse_args()

    jobs = load_jobs(args.config_path, overwrite_override=args.overwrite)
    logger.info("Loaded %d table job(s) from %s", len(jobs), args.config_path)

    succeeded: list[str] = []
    failed: list[tuple[str, BaseException]] = []
    for job in jobs:
        try:
            run_job(job)
            succeeded.append(job.table_name)
        except (Exception, SystemExit) as exc:
            # generate_iceberg_metadata.py raises plain SystemExit for its own
            # validation errors (unknown --sort-by/--partition-by column, etc.),
            # which isn't an Exception subclass — must be caught explicitly here
            # so one bad table doesn't abort the whole batch (unless asked to).
            failed.append((job.table_name, exc))
            logger.error("%s: failed — %s", job.table_name, exc)
            if args.stop_on_error:
                break

    logger.info(
        "Done: %d succeeded, %d failed%s",
        len(succeeded), len(failed),
        f" ({', '.join(name for name, _ in failed)})" if failed else "",
    )
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
