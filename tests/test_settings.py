# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Unit tests for StoreSettings (memory/file mode + dir), the top-level flag
that controls whether each catalog's manifest store is in-memory or backed
by a persistent SQLite file.
"""

from pathlib import Path

import pytest
from pydantic import ValidationError

from icepeek.settings import StoreSettings


def test_default_mode_is_memory():
    assert StoreSettings().mode == "memory"


def test_default_dir_is_store():
    assert StoreSettings().dir == Path("./store")


def test_explicit_file_mode_and_dir():
    settings = StoreSettings.model_validate({"mode": "file", "dir": "/tmp/mystore"})
    assert settings.mode == "file"
    assert settings.dir == Path("/tmp/mystore")


def test_invalid_mode_raises():
    with pytest.raises(ValidationError):
        StoreSettings.model_validate({"mode": "postgres"})


def test_url_field_no_longer_exists():
    assert not hasattr(StoreSettings(), "url")
