# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
_HotReloadLoop: generic sleep-loop/executor-thread mechanics for
periodically calling a tick function off the event loop. Knows nothing
about catalogs, stores, or SQLite — that's SqliteCatalogBackend's job
(catalog_backend.py), which owns one of these and supplies its own
reconcile logic as tick_fn. Kept in its own file/class per the design
spec: a future backend's hot-reload strategy, if it has one at all, need
not look anything like this.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Callable

logger = logging.getLogger(__name__)


class _HotReloadLoop:
    def __init__(self, interval_seconds: float, tick_fn: Callable[[], None]) -> None:
        self._interval = interval_seconds
        self._tick_fn = tick_fn
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        if self._interval <= 0:
            return
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if self._task is None:
            return
        self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._task

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            await asyncio.sleep(self._interval)
            try:
                await loop.run_in_executor(None, self._tick_fn)
            except Exception:
                logger.exception("Hot-reload: unexpected error in reconcile pass")
