# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Regression test for the hot-reload threading fix: file-mode ManifestStore
engines must pass check_same_thread=False, since a hot-reloaded store is
constructed on a background executor thread but queried afterward from the
event-loop thread. Before the fix, only the :memory: branch disabled this
check — a file-mode engine built on one thread and queried from another
would raise sqlite3.ProgrammingError.
"""

from concurrent.futures import ThreadPoolExecutor

from icepeek.backends.sqlite.manifest_store import ManifestStore


def test_file_mode_store_built_on_one_thread_queryable_from_another(tmp_path):
    db_path = tmp_path / "test.db"

    with ThreadPoolExecutor(max_workers=1) as executor:
        store = executor.submit(ManifestStore, f"sqlite:///{db_path}").result()

    # Queried from the main thread — must not raise sqlite3.ProgrammingError.
    assert store.table_versions() == {}
