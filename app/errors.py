"""统一的 API 错误类型与 JSON 错误响应。"""

from __future__ import annotations


class APIError(Exception):
    """带 HTTP 状态码与机器可读错误码的业务异常。"""

    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


class NotFoundError(APIError):
    def __init__(self, kind: str, key: str) -> None:
        super().__init__(404, f"{kind.upper()}_NOT_FOUND", f"{kind}不存在: {key}")


class ConflictError(APIError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(409, code, message)


class BadRequestError(APIError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(400, code, message)


class DigestMismatchError(APIError):
    def __init__(self, message: str) -> None:
        super().__init__(500, "DIGEST_MISMATCH", message)
