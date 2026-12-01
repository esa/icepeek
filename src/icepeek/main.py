# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

import asyncio
import contextlib
import copy
import logging.config
import os

import uvicorn
from fastapi import FastAPI

from .backend import build_backend
from .settings import load_config
from .endpoints import config as config_endpoints
from .endpoints import namespaces as namespaces_endpoints
from .endpoints import tables as tables_endpoints
from .endpoints import plan as plan_endpoints
from .endpoints import stubs as stubs_endpoints
from .endpoints.health import router as health_router


def _build_log_config() -> dict:
    # uvicorn's loggers have propagate=False, so ICEPEEK_LOG_FILE's handler must be added to them directly, not just to root.
    config = copy.deepcopy(uvicorn.config.LOGGING_CONFIG)
    config["formatters"]["plain"] = {"format": "%(levelname)s %(name)s: %(message)s"}
    config["handlers"]["console"] = {
        "class": "logging.StreamHandler",
        "formatter": "plain",
        "stream": "ext://sys.stderr",
    }
    config["root"] = {"handlers": ["console"], "level": "INFO"}

    log_file = os.environ.get("ICEPEEK_LOG_FILE")
    if log_file:
        config["handlers"]["file"] = {
            "class": "logging.FileHandler",
            "formatter": "plain",
            "filename": log_file,
        }
        config["root"]["handlers"].append("file")
        config["loggers"]["uvicorn"]["handlers"].append("file")
        config["loggers"]["uvicorn.access"]["handlers"].append("file")
    return config


_LOG_CONFIG = _build_log_config()
logging.config.dictConfig(_LOG_CONFIG)
logger = logging.getLogger(__name__)

# Config is loaded once at import time (not inside lifespan) because whether
# {prefix} appears in route paths at all is a startup-time decision that has
# to be made before routers are built below.
_config = load_config()
_prefix_path = f"/v1/{_config.prefix}" if _config.prefix else "/v1"


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    backend = build_backend(_config)
    app.state.backend = backend
    app.state.ready = False

    async def _startup() -> None:
        # Runs as a background task so the port opens (and /healthz responds)
        # immediately instead of only after every catalog finishes loading.
        # A single catalog's own load failure is isolated inside
        # backend.start() and does not raise here; a failure here (config
        # parsing already happened above, so this is something else going
        # wrong) still crashes the process, matching the old behavior where
        # a startup error failed uvicorn's lifespan directly.
        try:
            await backend.start(_config)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Catalog startup failed — exiting")
            os._exit(1)
        app.state.ready = True

    startup_task = asyncio.create_task(_startup())
    try:
        yield
    finally:
        startup_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await startup_task
        await backend.stop()


app = FastAPI(title="icepeek", lifespan=lifespan)

app.include_router(config_endpoints.build_router(_config.prefix))
app.include_router(health_router)
app.include_router(namespaces_endpoints.build_router(_prefix_path))
app.include_router(tables_endpoints.build_router(_prefix_path))
app.include_router(plan_endpoints.build_router(_prefix_path))
app.include_router(stubs_endpoints.build_router(_prefix_path))


def run() -> None:
    host = os.environ.get("ICEPEEK_HOST", "0.0.0.0")
    port = int(os.environ.get("ICEPEEK_PORT", "8080"))
    uvicorn.run("icepeek.main:app", host=host, port=port, reload=False, log_config=_LOG_CONFIG)
