# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Unit tests for the CatalogHandle/CatalogBackend ABCs. These are pure
interface-shape tests: no SQLite, no Iceberg data. They confirm that
abc.ABC actually enforces the contract at instantiation time (the reason
ABC was chosen over typing.Protocol for this project — see the design
spec) rather than only at type-check time.
"""

import pytest

from icepeek.backend import CatalogBackend, CatalogHandle


class _IncompleteHandle(CatalogHandle):
    """Missing every method except one — must not be instantiable."""

    async def plan(self, table, filter_expr):
        return []


class _CompleteHandle(CatalogHandle):
    async def list_tables(self):
        return []

    async def table_metadata(self, table):
        return None

    async def has_table(self, table):
        return False

    async def plan(self, table, filter_expr):
        return []


class _IncompleteBackend(CatalogBackend):
    async def get(self, name):
        return None


class _CompleteBackend(CatalogBackend):
    async def get(self, name):
        return None

    async def list_names(self):
        return []

    async def start(self, config):
        pass

    async def stop(self):
        pass


def test_incomplete_catalog_handle_cannot_be_instantiated():
    with pytest.raises(TypeError):
        _IncompleteHandle()


def test_complete_catalog_handle_can_be_instantiated():
    _CompleteHandle()  # must not raise


def test_incomplete_catalog_backend_cannot_be_instantiated():
    with pytest.raises(TypeError):
        _IncompleteBackend()


def test_complete_catalog_backend_can_be_instantiated():
    _CompleteBackend()  # must not raise
