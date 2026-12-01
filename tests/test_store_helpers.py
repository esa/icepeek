# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Unit tests for pure-Python store helpers (table_key, _store_url_for).
Neither touches Avro or a live server: table_key is string formatting, and
_store_url_for only computes a SQLAlchemy URL (and creates a directory in
file mode) — it does not open a database connection.
"""

import re

from icepeek.settings import StoreSettings
from icepeek.backends.sqlite.manifest_store import table_key
from icepeek.backends.sqlite.store_paths import _new_store_url_for, _should_reload, _store_url_for


def test_table_key_returns_table_name():
    assert table_key("orders") == "orders"


def test_store_url_for_memory_mode():
    settings = StoreSettings(mode="memory")
    assert _store_url_for(settings, "hats") == "sqlite:///:memory:"


def test_store_url_for_file_mode_creates_dir(tmp_path):
    store_dir = tmp_path / "nested" / "store"
    settings = StoreSettings(mode="file", dir=store_dir)
    url = _store_url_for(settings, "hats")
    assert re.fullmatch(
        rf"sqlite:///{re.escape(str(store_dir))}/hats_\d{{8}}_\d{{6}}\.db", url
    )
    assert store_dir.is_dir()


def test_store_url_for_file_mode_different_catalogs(tmp_path):
    settings = StoreSettings(mode="file", dir=tmp_path)
    url_a = _store_url_for(settings, "catalog_a")
    url_b = _store_url_for(settings, "catalog_b")
    assert url_a != url_b
    assert re.search(r"catalog_a_\d{8}_\d{6}\.db$", url_a)
    assert re.search(r"catalog_b_\d{8}_\d{6}\.db$", url_b)


def test_store_url_for_file_mode_reuses_existing_file(tmp_path):
    (tmp_path / "hats_20250101_000000.db").touch()
    settings = StoreSettings(mode="file", dir=tmp_path)
    url = _store_url_for(settings, "hats")
    assert url == f"sqlite:///{tmp_path / 'hats_20250101_000000.db'}"


def test_store_url_for_file_mode_picks_latest_of_several(tmp_path):
    (tmp_path / "hats_20250101_000000.db").touch()
    (tmp_path / "hats_20260601_120000.db").touch()
    (tmp_path / "hats_20250615_083000.db").touch()
    settings = StoreSettings(mode="file", dir=tmp_path)
    url = _store_url_for(settings, "hats")
    assert url == f"sqlite:///{tmp_path / 'hats_20260601_120000.db'}"


def test_store_url_for_file_mode_ignores_old_format_file(tmp_path):
    # A bare "<catalog>.db" file from before the timestamped naming scheme
    # must not be recognised as an existing match.
    (tmp_path / "hats.db").touch()
    settings = StoreSettings(mode="file", dir=tmp_path)
    url = _store_url_for(settings, "hats")
    assert re.fullmatch(
        rf"sqlite:///{re.escape(str(tmp_path))}/hats_\d{{8}}_\d{{6}}\.db", url
    )


def test_store_url_for_file_mode_does_not_match_other_catalog_prefix(tmp_path):
    # A file belonging to catalog "hats_extra" must not be picked up when
    # resolving catalog "hats", even though it shares the "hats_" prefix.
    (tmp_path / "hats_extra_20250101_000000.db").touch()
    settings = StoreSettings(mode="file", dir=tmp_path)
    url = _store_url_for(settings, "hats")
    assert "hats_extra" not in url
    assert re.fullmatch(
        rf"sqlite:///{re.escape(str(tmp_path))}/hats_\d{{8}}_\d{{6}}\.db", url
    )


def test_new_store_url_for_memory_mode():
    settings = StoreSettings(mode="memory")
    assert _new_store_url_for(settings, "hats") == "sqlite:///:memory:"


def test_new_store_url_for_never_reuses_existing_file(tmp_path):
    existing = tmp_path / "hats_20250101_000000.db"
    existing.touch()
    settings = StoreSettings(mode="file", dir=tmp_path)

    # Contrast: _store_url_for would reuse the existing file...
    assert _store_url_for(settings, "hats") == f"sqlite:///{existing}"

    # ...but _new_store_url_for always mints a fresh one instead.
    url = _new_store_url_for(settings, "hats")
    assert url != f"sqlite:///{existing}"
    assert re.fullmatch(
        rf"sqlite:///{re.escape(str(tmp_path))}/hats_\d{{8}}_\d{{6}}\.db", url
    )


def test_should_reload_memory_mode_always_true(tmp_path):
    settings = StoreSettings(mode="memory")
    assert _should_reload(settings, "hats") is True


def test_should_reload_file_mode_true_when_file_missing(tmp_path):
    settings = StoreSettings(mode="file", dir=tmp_path)
    assert _should_reload(settings, "hats") is True


def test_should_reload_file_mode_false_when_file_exists(tmp_path):
    settings = StoreSettings(mode="file", dir=tmp_path)
    (tmp_path / "hats_20250101_000000.db").touch()
    assert _should_reload(settings, "hats") is False


def test_should_reload_file_mode_true_when_only_old_format_file_exists(tmp_path):
    settings = StoreSettings(mode="file", dir=tmp_path)
    (tmp_path / "hats.db").touch()
    assert _should_reload(settings, "hats") is True
