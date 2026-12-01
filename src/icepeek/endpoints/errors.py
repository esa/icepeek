# Copyright (c) European Space Agency, 2026.
#
# This file is subject to the terms and conditions defined in file
# 'LICENSE.txt', which is part of this source code package. No part of the
# package, including this file, may be copied, modified, propagated, or
# distributed except according to the terms contained in the file
# 'LICENSE.txt'.

from fastapi.responses import JSONResponse


def _iceberg_error(message: str, error_type: str, code: int) -> JSONResponse:
    return JSONResponse(
        status_code=code,
        content={"error": {"message": message, "type": error_type, "code": code}},
    )


def _decode_namespace(s: str) -> tuple[str, ...]:
    return tuple(s.split("\x1f")) if s else ()
