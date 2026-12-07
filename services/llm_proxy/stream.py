"""Ограниченное наблюдение SSE без изменения пересылаемых байтов."""

from __future__ import annotations

import json
import re
from typing import Any

_FRAME_END = re.compile(rb"(?:\r\n|\r(?!\n)|(?<!\r)\n){2}")
_LINE_END = re.compile(r"\r\n|\r|\n")
_INCOMPLETE_REASONS = {"max_output_tokens", "max_messages", "content_filter", "steered"}
_RESPONSE_ERROR_CODES = {
    "server_error",
    "rate_limit_exceeded",
    "invalid_prompt",
    "data_residency_mismatch",
    "bio_policy",
    "misalignment_policy_violation",
    "vector_store_timeout",
    "invalid_image",
    "invalid_image_format",
    "invalid_base64_image",
    "invalid_image_url",
    "image_too_large",
    "image_too_small",
    "image_parse_error",
    "image_content_policy_violation",
    "invalid_image_mode",
    "image_file_too_large",
    "unsupported_image_media_type",
    "empty_image_file",
    "failed_to_download_image",
    "image_file_not_found",
    "subscription_sharing_user_not_eligible",
    "subscription_sharing_usage_limit_exceeded",
    "subscription_sharing_usage_unavailable",
    "subscription_sharing_unsupported_capability",
    "subscription_sharing_route_not_supported",
    "subscription_sharing_invalid_user",
    "chatpass_v2_scope_not_authorized",
    "chatpass_v2_invalid_authorization_context",
    "subscription_sharing_user_unavailable",
}


def provider_error_code(value: object) -> str | None:
    return value if isinstance(value, str) and value in _RESPONSE_ERROR_CODES else None


class SSEObserver:
    def __init__(self, max_event_bytes: int = 1_048_576) -> None:
        self.buffer = b""
        self._first_frame = True
        self._skip_lf = False
        self.limit = max_event_bytes
        self.terminal: str | None = None
        self.reason: str | None = None
        self.sse_error = False
        self.error_code: str | None = None
        self.usage: dict[str, Any] | None = None
        self.model: object = None

    def failure_details(self) -> dict[str, str | bool]:
        details: dict[str, str | bool] = {}
        if self.terminal is not None:
            details["terminal_event"] = self.terminal
        if self.sse_error:
            details["sse_error"] = True
        if reason := self.reason or self.error_code:
            details["reason"] = reason
        return details

    def feed(self, chunk: bytes) -> None:
        if self._skip_lf and chunk:
            # CR was already consumed as a line end. LF only completes its pair.
            chunk = chunk.removeprefix(b"\n")
            self._skip_lf = False
        self.buffer += chunk
        while boundary := _FRAME_END.search(self.buffer):
            if boundary.start() > self.limit:
                raise ValueError("sse_event_too_large")
            frame = self.buffer[: boundary.start()]
            end = boundary.end()
            self._skip_lf = end == len(self.buffer) and self.buffer.endswith(b"\r")
            self.buffer = self.buffer[end:]
            self._event(frame)
        if (
            len(self.buffer) > self.limit
            and len(self.buffer.rstrip(b"\r\n")) > self.limit
        ):
            raise ValueError("sse_event_too_large")

    def _event(self, frame: bytes) -> None:
        encoding = "utf-8-sig" if self._first_frame else "utf-8"
        lines = _LINE_END.split(frame.decode(encoding))
        self._first_frame = False
        data = "\n".join(
            line[5:].removeprefix(" ") for line in lines if line.startswith("data:")
        )
        if not data or data == "[DONE]":
            return
        event = json.loads(data)
        if not isinstance(event, dict):
            raise ValueError("invalid_sse_event")
        kind = event.get("type")
        if kind == "error":
            self.sse_error = True
            if self.error_code is None:
                self.error_code = provider_error_code(event.get("code"))
            return
        if isinstance(kind, str) and kind in {
            "response.completed",
            "response.incomplete",
            "response.failed",
        }:
            if self.terminal is not None:
                raise ValueError("duplicate_terminal_event")
            self.terminal = kind
            response = event.get("response", {})
            if not isinstance(response, dict):
                return
            usage = response.get("usage")
            self.usage = usage if isinstance(usage, dict) else None
            self.model = response.get("model")
            if kind == "response.failed":
                detail = response.get("error")
                code = detail.get("code") if isinstance(detail, dict) else None
                self.reason = provider_error_code(code)
            elif kind == "response.incomplete":
                detail = response.get("incomplete_details")
                reason = detail.get("reason") if isinstance(detail, dict) else None
                if isinstance(reason, str) and reason in _INCOMPLETE_REASONS:
                    self.reason = reason
