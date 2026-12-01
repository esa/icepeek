# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter()


@router.get("/healthz")
async def healthz():
    # Liveness: the process is up and its event loop is responsive. Doesn't
    # touch backend state, so it stays 200 even while catalogs are still
    # loading (initial startup can take a while for large tables).
    return JSONResponse({"status": "ok"})


@router.get("/readyz")
async def readyz(request: Request):
    if not request.app.state.ready:
        return JSONResponse({"status": "loading"}, status_code=503)
    return JSONResponse({"status": "ready"})
