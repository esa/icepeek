# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

"""
Unit tests for _HotReloadLoop: the generic sleep-loop/executor-thread
mechanics extracted out of the SQLite backend's hot-reload machinery.
Uses a very short interval and a counting fake tick_fn instead of any
real catalog/store work, so these tests run in well under a second.
"""

import asyncio

from icepeek.backends.sqlite.hot_reload import _HotReloadLoop


def test_start_is_noop_when_interval_is_zero():
    loop = _HotReloadLoop(0, tick_fn=lambda: None)
    loop.start()
    assert loop._task is None


def test_tick_fn_is_called_on_schedule():
    calls = []

    async def _run():
        loop = _HotReloadLoop(0.05, tick_fn=lambda: calls.append(1))
        loop.start()
        await asyncio.sleep(0.17)  # ~3 ticks at 0.05s each
        await loop.stop()

    asyncio.run(_run())
    assert len(calls) >= 2


def test_stop_before_start_is_noop():
    async def _run():
        loop = _HotReloadLoop(60, tick_fn=lambda: None)
        await loop.stop()  # must not raise even though start() was never called

    asyncio.run(_run())


def test_stop_cancels_the_running_task():
    async def _run():
        loop = _HotReloadLoop(60, tick_fn=lambda: None)
        loop.start()
        assert loop._task is not None
        await loop.stop()
        assert loop._task.cancelled() or loop._task.done()

    asyncio.run(_run())


def test_tick_fn_exception_does_not_kill_the_loop():
    calls = []

    def _tick():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("boom")

    async def _run():
        loop = _HotReloadLoop(0.05, tick_fn=_tick)
        loop.start()
        await asyncio.sleep(0.17)
        await loop.stop()

    asyncio.run(_run())
    # The first tick raised; the loop must still have run subsequent ticks.
    assert len(calls) >= 2
