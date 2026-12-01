# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Timestamped-file URL/reuse helpers for the SQLite manifest store.
Selecting which sqlite:/// URL a catalog's store should use — reuse an
existing persistent file, or mint a brand-new one — is a distinct concern
from the store's SQL/query logic (manifest_store.py), so it lives here.
"""

from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ...settings import StoreSettings

_DB_TIMESTAMP_FORMAT = "%Y%m%d_%H%M%S"


def _latest_db_file(store_dir: "Path", catalog_name: str) -> "Path | None":
    """Return the most recent <catalog_name>_<timestamp>.db file for this
    catalog in store_dir, or None if none exist. "Most recent" is determined
    by the timestamp embedded in the filename (zero-padded, so lexicographic
    order == chronological order), not filesystem mtime.

    Old bare <catalog_name>.db files (pre-dating this naming scheme) are not
    recognised — only the new timestamped pattern counts as an existing file.
    """
    pattern = re.compile(rf"^{re.escape(catalog_name)}_\d{{8}}_\d{{6}}\.db$")
    candidates = sorted(
        p for p in store_dir.glob(f"{catalog_name}_*.db") if pattern.match(p.name)
    )
    return candidates[-1] if candidates else None


def _mint_db_path(store_settings: "StoreSettings", catalog_name: str) -> "Path":
    """Compute a brand-new, never-before-used <catalog_name>_<timestamp>.db
    path, creating store_dir if needed."""
    store_settings.dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime(_DB_TIMESTAMP_FORMAT)
    return store_settings.dir / f"{catalog_name}_{timestamp}.db"


def _store_url_for(store_settings: "StoreSettings", catalog_name: str) -> str:
    """Compute the SQLAlchemy URL for a single catalog's store, per store.mode."""
    if store_settings.mode == "memory":
        return "sqlite:///:memory:"
    store_settings.dir.mkdir(parents=True, exist_ok=True)
    existing = _latest_db_file(store_settings.dir, catalog_name)
    if existing is not None:
        return f"sqlite:///{existing}"
    return f"sqlite:///{_mint_db_path(store_settings, catalog_name)}"


def _new_store_url_for(store_settings: "StoreSettings", catalog_name: str) -> str:
    """Like _store_url_for, but NEVER reuses an existing file. Used for every
    hot-reload rebuild, including a catalog that just reappeared in
    config.yaml after being removed: reusing a stray existing file here (as
    _store_url_for would) risks a concurrent DROP/reinsert corrupting a
    store some in-flight request may still be reading from, or silently
    resurrecting old data instead of rebuilding from current Iceberg
    metadata."""
    if store_settings.mode == "memory":
        return "sqlite:///:memory:"
    return f"sqlite:///{_mint_db_path(store_settings, catalog_name)}"


def _should_reload(store_settings: "StoreSettings", catalog_name: str) -> bool:
    """Return True if this catalog's store should be (re)built from Avro on
    this startup, False if an existing persistent file can be used as-is.

    This is a startup-time bootstrap heuristic only — it is not consulted by
    anything other than the one-time decision made at startup.
    """
    if store_settings.mode == "memory":
        return True  # no persistent file ever exists between runs
    return _latest_db_file(store_settings.dir, catalog_name) is None
