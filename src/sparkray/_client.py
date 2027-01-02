"""Official SparkRay client for Python 3.11+.

SparkRay runs image, video, audio and text models behind one API, billed in USD,
pay as you go. This module covers:

* the unified task endpoints (``/v1/tasks``): create, read, list, wait, purge;
* the free quote and a spend guard built on it (``SparkRayClient.run``);
* retrying a task from its retained request;
* streaming text from a model (``SparkRayClient.stream``);
* uploads, output download links, the asset library, balance and usage;
* webhook signature verification (a module-level function, so a web handler can
  use it without building a client).

Depends on the standard library only. Money is handled as ``decimal.Decimal`` and
travels as decimal strings; it is never compared as a binary float.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import contextvars
import functools
import hashlib
import hmac
import http.client
import json
import math
import os
import random
import re
import select
import shutil
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import weakref
import zlib
from collections import deque
from collections.abc import (
    AsyncIterator,
    Callable,
    Coroutine,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor
from concurrent.futures import wait as wait_futures
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from pathlib import Path
from types import TracebackType
from typing import IO, Any, NotRequired, TypedDict

# The API origin. Unified endpoints live under /v1, the job surface under /api/v1; the client
# picks the right prefix for every call.
API_BASE_URL = "https://api.sparkray.ai"
JOBS_PREFIX = "/api/v1"
REQUEST_TIMEOUT_SECONDS = 30.0
# Creating a task hands it on before answering, and a stalled hand-over is answered after about
# 28 seconds. 30 would leave almost no margin to receive that answer and the task ID in it.
CREATE_TIMEOUT_SECONDS = 40.0
# A prompt rewrite tries up to four models for 10 s each, then has up to 10 s to settle the charge.
REWRITE_TIMEOUT_SECONDS = 50.0
# Sending bytes is not an API call. A large file in 30 seconds would demand an uplink most people
# do not have, and the failure reads as a network fault when it is really this client hanging up
# on itself.
UPLOAD_TIMEOUT_SECONDS = 10.0 * 60.0
# How long a stream may stay silent before the read is abandoned. A local bound, not a service
# guarantee.
STREAM_IDLE_TIMEOUT_SECONDS = 5.0 * 60.0
# A task's deadlineAt is createdAt plus 20 minutes. Waiting stops at deadlineAt plus a grace
# period; when a record carries neither timestamp the wait falls back to the sum of the two.
TASK_DEADLINE_SECONDS = 20.0 * 60.0
WAIT_GRACE_SECONDS = 60.0
WAIT_TIMEOUT_SECONDS = TASK_DEADLINE_SECONDS + WAIT_GRACE_SECONDS
POLL_INITIAL_SECONDS = 2.0
POLL_MAX_SECONDS = 20.0
POLL_HINT_HEADER = "X-SparkRay-Poll-After-Ms"
POLL_HINT_MIN_SECONDS = 0.5
POLL_HINT_MAX_SECONDS = 30.0
POLL_ERROR_BASE_SECONDS = 3.0
POLL_ERROR_CAP_SECONDS = 30.0
_MAX_PARSED_RETRY_AFTER_SECONDS = 365.0 * 86400.0
DEFAULT_POOL_MAX_IDLE_PER_HOST = 32
DEFAULT_POOL_IDLE_TIMEOUT_SECONDS = 60.0
DEFAULT_ASYNC_MAX_WORKERS = 32
TERMINAL_STATES = frozenset({"succeeded", "failed", "canceled", "expired"})
ACTIVE_STATES = frozenset({"queued", "running"})
FAILED_STATES = TERMINAL_STATES - {"succeeded"}
# The single source of the version. It lives here rather than in __init__.py because __init__
# imports this module, so reading it the other way round would be a circular import; and the tests
# load this file as a standalone module with no parent package, where a relative import is bound to
# fail. Both __init__.py and pyproject read it from here.
__version__ = "0.2.2"

# Local ceiling on response bodies. See _read_capped: this number is ours, not the contract's.
MAX_RESPONSE_BYTES = 8 * 1024 * 1024
_READ_CHUNK = 64 * 1024

# Automatic retries: bounded, exponential with jitter, honouring Retry-After when the server sends
# one. A Retry-After longer than MAX_RETRY_AFTER_SECONDS is surfaced instead of slept through.
DEFAULT_MAX_RETRIES = 2
RETRY_BASE_SECONDS = 0.5
RETRY_CAP_SECONDS = 8.0
MAX_RETRY_AFTER_SECONDS = 60.0
RETRYABLE_HTTP = frozenset({429, 500, 502, 503, 504})
# A create refused with one of these is about that request alone; other rows of a batch go on.
_ROW_REFUSED_HTTP = frozenset({400, 404, 409, 413, 422})
# The ``error.type`` and ``error.code`` the server sends with each of them. A gateway in between may
# answer the same status in the same format, but with values of its own.
_CREATE_REFUSALS = frozenset({
    (400, "invalid_request_error", "invalid_request"),
    (404, "invalid_request_error", "model_not_found"),
    (409, "invalid_request_error", "invalid_request"),
    (413, "invalid_request_error", "invalid_request"),
    (413, "invalid_request_error", "payload_too_large"),
    (422, "api_error", "task_creation_failed"),
})
# How long a create that got no answer may still be about to create its task. Until then, a price
# refusal under the same key does not prove that there is none.
_UNANSWERED_SECONDS = 60.0
# run_batch(retry_failed=True) redoes a failed row under "<key>-r1", "<key>-r2", ... up to this.
BATCH_REDO_LIMIT = 20

# Permissions an API key can hold. A call the key is not allowed to make answers 403.
KEY_CAPABILITIES = frozenset({
    "run_models",
    "read_tasks",
    "read_usage",
    "read_balance",
    "read_assets",
    "manage_assets",
    "purge_tasks",
})

# Machine-readable reasons the job surface attaches to a failed response as ``data.reason``.
# The server may add reasons later, so treat the set as open: SparkRayApiError.reason carries any
# string the server sends, unchanged. ``error.reason`` of the unified surface has a few of its own:
# IP_NOT_ALLOWED, MODEL_NOT_AVAILABLE and UNSUPPORTED_PARAMETER.
ERROR_REASONS = frozenset({
    "ASSET_UNAVAILABLE",
    "CONFLICT",
    "CONTENT_REJECTED",
    "ENHANCEMENT_FAILED",
    "ENHANCEMENT_UNAVAILABLE",
    "IDEMPOTENCY_CONFLICT",
    "INPUT_INVALID",
    "INVALID_FILTER",
    "INVALID_PILOT",
    "LIBRARY_FULL",
    "NOTICE_OPTIONS_CONFLICT",
    "PILOT_PENDING",
    "PRICE_CHANGED",
    "QUOTE_REQUIRED",
    "REQUEST_ALREADY_RECEIVED",
    "RETRY_IN_BATCH",
    "RETRY_UNAVAILABLE",
    "WAVE_LIMIT",
    "WAVE_STAGE_CHANGED",
})
# The subset that concerns the asset library and stored outputs.
ASSET_ERROR_REASONS = frozenset({"ASSET_UNAVAILABLE", "LIBRARY_FULL"})

# The upload ticket does not restrict the content type: whether a model accepts a file is decided
# when the task input is validated. This table only infers a type from a file name, for
# upload_file; any other type can be passed explicitly.
CONTENT_TYPE_BY_SUFFIX = {
    ".doc": "application/msword",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".gif": "image/gif",
    ".jpeg": "image/jpeg",
    ".jpg": "image/jpeg",
    ".key": "application/vnd.apple.keynote",
    ".markdown": "text/markdown",
    ".md": "text/markdown",
    ".mp3": "audio/mpeg",
    ".mp4": "video/mp4",
    ".numbers": "application/vnd.apple.numbers",
    ".pages": "application/vnd.apple.pages",
    ".pdf": "application/pdf",
    ".png": "image/png",
    ".ppt": "application/vnd.ms-powerpoint",
    ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ".safetensors": "application/octet-stream",
    ".txt": "text/plain",
    ".wav": "audio/wav",
    ".webm": "video/webm",
    ".webp": "image/webp",
    ".xls": "application/vnd.ms-excel",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
}

# Webhooks: ``X-SparkRay-Signature: v1=<hex>`` where the hex is
# HMAC-SHA256(secret, "<X-SparkRay-Timestamp>.<raw body>").
WEBHOOK_TOLERANCE_SECONDS = 300
WEBHOOK_MAX_BODY_BYTES = 1024 * 1024
WEBHOOK_SIGNATURE_HEADER = "X-SparkRay-Signature"
WEBHOOK_PREVIOUS_SIGNATURE_HEADER = "X-SparkRay-Previous-Signature"
WEBHOOK_TIMESTAMP_HEADER = "X-SparkRay-Timestamp"
WEBHOOK_EVENT_HEADER = "X-SparkRay-Event"
WEBHOOK_DELIVERY_HEADER = "X-SparkRay-Delivery"
WEBHOOK_SIGNATURE_PREFIX = "v1="
WEBHOOK_EVENTS = frozenset({"task.succeeded", "task.failed", "webhook.test"})

REQUEST_ID_HEADERS = ("X-SparkRay-Request-Id", "X-Request-Id")
TASK_ID_HEADER = "X-SparkRay-Task-Id"

# Prefix of a saved asset's stable reference, as in ``sparkray://a/ast_...``.
ASSET_URI_PREFIX = "sparkray://a/"
# Only used to cut the default name of an uploaded file; a name passed explicitly is the server's
# to judge.
ASSET_NAME_MAX_CHARS = 80
# Orders of an asset listing. An unknown sort is refused here rather than spending a request on a
# listing in an order nobody asked for.
ASSET_SORTS = frozenset({"recent", "oldest", "name", "size"})
ASSET_SOURCES = frozenset({"task_output", "upload"})

# Where a model's result list commonly appears inside ``output``. Outputs are model-specific JSON,
# so none of these is guaranteed; output_urls looks through all of them.
OUTPUT_LIST_KEYS = (
    "assets", "images", "videos", "audios", "outputs", "files", "resultUrls", "urls", "data",
)

# What to do about a job-surface business code. These are the cases where blind retrying is either
# useless or wrong.
RECOVERY_BY_CODE: Mapping[int, str] = {
    413: (
        "the request is too large, and sending it unchanged fails again. For media inside a model "
        "input, upload the file and send its sparkray:// reference instead"
    ),
    40004: (
        "the request is valid but this parameter combination is not supported: change the "
        "parameter named in the message, or pick another model. The identical request fails again"
    ),
    40201: "the balance is too low for this request: add funds, then send it again",
    40202: (
        "a spend cap of this key or workspace is reached: raise the cap in the Console, wait for "
        "the period to reset, or use another key"
    ),
    40301: (
        "this key may not run that model: allow it for the key in the Console, or use another key"
    ),
    40302: "this key does not accept calls from this IP address: call from an allowed address",
    40303: (
        "this model is not available to this account: pick another model. Changing the key or its "
        "permissions does not help"
    ),
    40310: (
        "the account's email address is not verified: verify it, then send the request again. "
        "Changing the key or its permissions does not help"
    ),
    40901: (
        "the price rose, and nothing was charged: quote again and review the new price. To accept "
        "it, create the task again with the new expectedCost under a new Idempotency-Key. Do not "
        "send the old key again: it may be used up. If an earlier call with that key got no "
        "answer, first wait a minute and look for its task"
    ),
    42901: (
        "too many active tasks: wait for a running task to finish before creating another. "
        "Retrying sooner does not help"
    ),
}

TransportResult = tuple[int, Mapping[str, str], bytes]
Transport = Callable[[str, str, Mapping[str, str], bytes | None, float], TransportResult]
StreamTransportResult = tuple[int, Mapping[str, str], Iterable[bytes]]
StreamTransport = Callable[
    [str, str, Mapping[str, str], bytes | None, float], StreamTransportResult
]
UsdAmount = str | Decimal | int | float


# ── Errors ────────────────────────────────────────────────────────────────


class SparkRayError(Exception):
    """Base class of every error this package raises on purpose.

    An error that belongs to a paid create says what is needed to recover without paying twice:

    - ``task_id``: the task exists and is billed normally. Fetch it by this ID; never resubmit.
    - ``idempotency_key``: the key the create was sent under, including a generated one.
    - ``outcome_unknown``: the task may or may not exist. Sending the identical request again
      under ``idempotency_key`` returns the existing task instead of creating a second paid one.

    Errors of ``run_batch`` add ``results`` and ``rows``.
    """

    task_id: str | None = None
    idempotency_key: str | None = None
    outcome_unknown: bool = False
    #: ``run_batch`` only: one entry per row in manifest order, None where there is no result.
    results: list[dict[str, Any] | None] | None = None
    #: ``run_batch`` only: one BatchRow per row. Pass it back as ``resume``.
    rows: list[BatchRow] | None = None


class SparkRayApiError(SparkRayError, RuntimeError):
    """A failed SparkRay request: an HTTP error, a failure envelope or a network failure.

    Both response dialects are read into the same fields:

    - ``status``: the HTTP status (0 when no response arrived).
    - ``code``: the job surface's numeric business code (for example ``40201``), or the unified
      surface's string code (for example ``"invalid_api_key"``); None when absent.
    - ``type``: the unified surface's ``error.type`` (for example ``"permission_error"``).
    - ``message``: the server's message, or a local description.
    - ``reason``: ``data.reason`` of the job surface (see ERROR_REASONS) or ``error.reason`` of the
      unified surface, passed through verbatim.
    - ``request_id``: quote it to support.
    - ``retry_after_seconds``: the server's Retry-After, when it sent one.

    Branch on the class, ``code`` or ``reason`` rather than on the message text.
    """

    default_recovery = ""
    _recovery: str | None = None

    def __init__(
        self,
        message: str,
        *,
        status: int = 0,
        code: int | str | None = None,
        error_type: str | None = None,
        request_id: str = "",
        retry_after_seconds: float | None = None,
        reason: str | None = None,
        param: str | None = None,
        capability: str | None = None,
        task_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.type = error_type
        self.request_id = request_id
        self.retry_after_seconds = retry_after_seconds
        self.reason = reason
        self.param = param
        #: The key permission this call needs, when the client knows it.
        self.capability = capability
        #: On a create: the task that exists. Elsewhere: ``X-SparkRay-Task-Id`` of the response.
        self.task_id = task_id

    @property
    def recovery(self) -> str:
        """What to do about this error, or an empty string when there is nothing specific."""
        if self._recovery is not None:
            return self._recovery
        if self.outcome_unknown:
            return (
                "the task may exist: send the identical request again with the same "
                "idempotency_key. An existing task is returned, not charged a second time"
            )
        if isinstance(self.code, int) and self.code in RECOVERY_BY_CODE:
            return RECOVERY_BY_CODE[self.code]
        if self.status == 400 and self.reason == "UNSUPPORTED_PARAMETER":
            return RECOVERY_BY_CODE[40004]
        if self.status == 413:
            return RECOVERY_BY_CODE[413]
        return self.default_recovery


class SparkRayConnectionError(SparkRayApiError):
    """No response arrived (DNS, connection refused or reset, TLS failure)."""


class SparkRayInvalidRequestError(SparkRayApiError):
    """400: the request itself is wrong. The identical request fails again."""


class SparkRayAuthenticationError(SparkRayApiError):
    """401: the API key is missing, malformed, unknown, revoked or expired, or the account is
    inactive."""

    default_recovery = "check SPARKRAY_API_KEY: the key must be a valid, active sk-sr- key"


class SparkRayBillingError(SparkRayApiError):
    """402: the request cannot be paid for."""


class SparkRayInsufficientBalanceError(SparkRayBillingError):
    """402 / 40201: the balance does not cover the amount this request would reserve."""

    default_recovery = RECOVERY_BY_CODE[40201]


class SparkRaySpendCapExceededError(SparkRayBillingError):
    """402 / 40202: a spend cap of the key or the workspace is reached."""

    default_recovery = RECOVERY_BY_CODE[40202]


class SparkRayPermissionError(SparkRayApiError):
    """403: the key or the account may not do this."""


class SparkRayModelNotAllowedError(SparkRayPermissionError):
    """403 / 40301: the key may not run this model."""

    default_recovery = RECOVERY_BY_CODE[40301]


class SparkRayIpNotAllowedError(SparkRayPermissionError):
    """403 / 40302: the key does not accept calls from this client IP address."""

    default_recovery = RECOVERY_BY_CODE[40302]


class SparkRayModelUnavailableError(SparkRayPermissionError):
    """403 / 40303: this account cannot use this model, whichever key it uses."""

    default_recovery = RECOVERY_BY_CODE[40303]


class SparkRayEmailNotVerifiedError(SparkRayPermissionError):
    """403 / 40310: the account's email address is not verified. Blocks uploads, imports and new
    keys; running models is not affected."""

    default_recovery = RECOVERY_BY_CODE[40310]


class SparkRayMissingCapabilityError(SparkRayPermissionError):
    """403: the key lacks the permission (``capability``) this call needs.

    Topping up does not help; grant the permission to the key, or use a key that has it.
    """

    @property
    def recovery(self) -> str:
        what = f"the {self.capability} permission" if self.capability else "the permission"
        return (
            f"this API key lacks {what}: grant it to the key in the Console, "
            "or use a key that has it"
        )


class SparkRayNotFoundError(SparkRayApiError):
    """404: unknown ID or endpoint. A key only sees the tasks it created itself, so another key's
    task ID answers 404 as well."""


class SparkRayConflictError(SparkRayApiError):
    """409: the request conflicts with the current state."""


class SparkRayPriceChangedError(SparkRayConflictError):
    """409 / 40901: the reservation would exceed the ``expectedCost`` sent, or the price rose during
    submission. The refused request was not charged.

    Never resubmitted automatically: accepting a higher price is the caller's decision, and it needs
    a new Idempotency-Key. With ``outcome_unknown``, an earlier attempt of the same call got no
    answer and may have created the task: ``recovery`` says how to find out first.
    """

    default_recovery = RECOVERY_BY_CODE[40901]


class SparkRayIdempotencyConflictError(SparkRayConflictError):
    """409: this Idempotency-Key was already used for a different request."""

    default_recovery = (
        "this Idempotency-Key belongs to a different request: resend the original request "
        "unchanged, or use a new key for the changed request"
    )


class SparkRayGoneError(SparkRayApiError):
    """410: the output is no longer available."""


class SparkRayRateLimitError(SparkRayApiError):
    """429: too many requests. Retried automatically within the retry budget."""

    default_recovery = "back off and retry; honour retry_after_seconds when it is set"


class SparkRayConcurrencyLimitError(SparkRayRateLimitError):
    """429 / 42901: too many active tasks. Never retried automatically; it clears only when a
    running task finishes."""

    default_recovery = RECOVERY_BY_CODE[42901]


class SparkRayServerError(SparkRayApiError):
    """5xx: a temporary server-side problem."""

    default_recovery = "a temporary server problem: retry later with backoff"


class SparkRayPricingUnavailableError(SparkRayServerError):
    """503 on a quote (or a create): pricing is temporarily unavailable.

    The spend guard treats this as "no price" and creates nothing.
    """

    default_recovery = (
        "pricing is temporarily unavailable: quote again shortly. Nothing was created"
    )


class SparkRayUploadError(SparkRayApiError):
    """The presigned PUT to object storage failed.

    Storage answers with its own status and an XML body rather than a SparkRay response, so there
    is no business ``code`` to branch on. A 403 here usually means a ticket header was altered or
    dropped.
    """


class SparkRayTimeoutError(SparkRayError, TimeoutError):
    """A local request or polling deadline elapsed; remote state is unknown."""

    def __init__(self, message: str, *, task_id: str | None = None) -> None:
        super().__init__(message)
        self.task_id = task_id


class SparkRayWaitTimeoutError(SparkRayTimeoutError):
    """Waiting for a task ran out of time. The task keeps running and is billed normally.

    ``task_id`` names it: resume with ``wait_for_terminal(error.task_id)``. Never resubmit.
    ``task`` is the last record read, or None when no poll succeeded.
    """

    def __init__(
        self, message: str, *, task_id: str, task: Mapping[str, Any] | None = None
    ) -> None:
        super().__init__(message, task_id=task_id)
        self.task = dict(task) if task is not None else None


class SparkRayTaskFailedError(SparkRayError, RuntimeError):
    """A task reached ``failed``, ``expired`` or ``canceled``.

    ``cost`` is the final charge when ``settled`` is true, and the reservation otherwise.
    """

    def __init__(self, task: Mapping[str, Any]) -> None:
        self.task = dict(task)
        self.task_id = str(task.get("taskId") or task.get("id") or "")
        self.state = str(task.get("state") or "")
        error_code = task.get("errorCode")
        error_message = task.get("errorMessage")
        self.error_code = error_code if isinstance(error_code, str) else None
        self.error_message = error_message if isinstance(error_message, str) else None
        self.settled = task.get("settled") is True
        cost = task.get("cost")
        self.cost = cost if isinstance(cost, str) else None
        detail = self.error_message or self.error_code or "no error detail"
        super().__init__(f"task {self.task_id} ended {self.state}: {detail}")


class SparkRaySpendGuardError(SparkRayError, RuntimeError):
    """The spend guard refused to create a task. Nothing was created and nothing was charged."""

    def __init__(self, message: str, *, quote: Mapping[str, Any] | None = None) -> None:
        super().__init__(message)
        self.quote = dict(quote) if isinstance(quote, Mapping) else None


class SparkRayQuoteUnusableError(SparkRaySpendGuardError):
    """The quote carries no usable price (missing, empty, unparseable, zero or negative amount).

    The guard fails closed: no usable price means no task.
    """


class SparkRayBudgetExceededError(SparkRaySpendGuardError):
    """The quote's worst case is above the caller's ``max_cost_usd``."""

    def __init__(
        self,
        message: str,
        *,
        quote: Mapping[str, Any],
        worst_case_usd: Decimal,
        max_cost_usd: Decimal,
    ) -> None:
        super().__init__(message, quote=quote)
        self.worst_case_usd = worst_case_usd
        self.max_cost_usd = max_cost_usd


class SparkRayStreamError(SparkRayError, RuntimeError):
    """A stream failed after it started: an error event, or a malformed chunk.

    ``partial_text`` is the text received before the failure; ``task_id`` names the task.
    A stream is never retried automatically: a retry is a second paid request.
    """

    def __init__(
        self,
        message: str,
        *,
        task_id: str | None = None,
        partial_text: str = "",
        code: str | int | None = None,
        error_type: str | None = None,
    ) -> None:
        super().__init__(message)
        self.task_id = task_id
        self.partial_text = partial_text
        self.code = code
        self.type = error_type


class SparkRayStreamInterruptedError(SparkRayStreamError):
    """The stream ended (EOF or a dropped connection) before ``data: [DONE]``."""


class SparkRayWebhookError(SparkRayError, ValueError):
    """A webhook delivery failed verification and must not be acted on.

    ``reason`` is machine-readable: ``body_too_large``, ``invalid_body``, ``invalid_secret``,
    ``missing_signature``, ``invalid_timestamp``, ``invalid_signature``, ``stale_timestamp``,
    ``invalid_json`` or ``invalid_payload``.
    """

    def __init__(self, reason: str, message: str) -> None:
        super().__init__(message)
        self.reason = reason


# Business codes of the job surface with a class of their own.
_CLASS_BY_ENVELOPE_CODE: Mapping[int, type[SparkRayApiError]] = {
    40004: SparkRayInvalidRequestError,
    40201: SparkRayInsufficientBalanceError,
    40202: SparkRaySpendCapExceededError,
    40301: SparkRayModelNotAllowedError,
    40302: SparkRayIpNotAllowedError,
    40303: SparkRayModelUnavailableError,
    40310: SparkRayEmailNotVerifiedError,
    40901: SparkRayPriceChangedError,
    42901: SparkRayConcurrencyLimitError,
}
# ``error.code`` values of the unified surface with a class of their own.
_CLASS_BY_UNIFIED_CODE: Mapping[str, type[SparkRayApiError]] = {
    "invalid_api_key": SparkRayAuthenticationError,
    "spend_cap_exceeded": SparkRaySpendCapExceededError,
    "rate_limit_exceeded": SparkRayRateLimitError,
    "not_found": SparkRayNotFoundError,
    "model_not_found": SparkRayNotFoundError,
}
# Reasons that settle the class. Servers from before they were added send none, so the codes and
# messages below still count, and a reason that is not listed here decides nothing.
_CLASS_BY_STATUS_AND_REASON: Mapping[tuple[int, str], type[SparkRayApiError]] = {
    (403, "IP_NOT_ALLOWED"): SparkRayIpNotAllowedError,
    (403, "MODEL_NOT_AVAILABLE"): SparkRayModelUnavailableError,
    (409, "IDEMPOTENCY_CONFLICT"): SparkRayIdempotencyConflictError,
    (409, "PRICE_CHANGED"): SparkRayPriceChangedError,
}
# ``error.code`` values that settle the class whatever the message says: the wording of these
# messages has changed before.
_CLASS_BY_STATUS_AND_CODE: Mapping[tuple[int, str], type[SparkRayApiError]] = {
    (402, "insufficient_balance"): SparkRayInsufficientBalanceError,
    (402, "spend_cap_exceeded"): SparkRaySpendCapExceededError,
    (403, "model_not_allowed"): SparkRayModelNotAllowedError,
    (403, "model_not_available"): SparkRayModelUnavailableError,
    (409, "idempotency_conflict"): SparkRayIdempotencyConflictError,
    (429, "concurrency_limit"): SparkRayConcurrencyLimitError,
}
# Stable English messages that refine a status, for responses whose code does not (the unified
# surface answers several kinds of 403 as "forbidden"); each entry applies to its own status only.
_CLASS_BY_MESSAGE: tuple[tuple[int, str, type[SparkRayApiError]], ...] = (
    (402, "insufficient balance", SparkRayInsufficientBalanceError),
    (402, "spend cap exceeded", SparkRaySpendCapExceededError),
    (403, "model not allowed", SparkRayModelNotAllowedError),
    (403, "ip not allowed", SparkRayIpNotAllowedError),
    (403, "model isn't available on this account", SparkRayModelUnavailableError),
    (409, "review the updated price", SparkRayPriceChangedError),
    (409, "new idempotency key", SparkRayIdempotencyConflictError),
    (429, "too many active tasks", SparkRayConcurrencyLimitError),
    (503, "pricing is temporarily unavailable", SparkRayPricingUnavailableError),
)
_CLASS_BY_STATUS: Mapping[int, type[SparkRayApiError]] = {
    400: SparkRayInvalidRequestError,
    401: SparkRayAuthenticationError,
    402: SparkRayBillingError,
    403: SparkRayPermissionError,
    404: SparkRayNotFoundError,
    409: SparkRayConflictError,
    410: SparkRayGoneError,
    413: SparkRayInvalidRequestError,
    429: SparkRayRateLimitError,
}


def _status_from_code(code: object, fallback: int) -> int:
    """The HTTP-like status a business code stands for: 40201 -> 402, 503 -> 503."""
    if isinstance(code, bool) or not isinstance(code, int):
        return fallback
    if 100 <= code < 600:
        return code
    if 10000 <= code < 60000:
        return code // 100
    return fallback


def _error_class(
    status: int, code: object, message: str, *, reason: str | None, pricing: bool
) -> type[SparkRayApiError]:
    if reason is not None and (status, reason) in _CLASS_BY_STATUS_AND_REASON:
        return _CLASS_BY_STATUS_AND_REASON[status, reason]
    if isinstance(code, int) and not isinstance(code, bool) and code in _CLASS_BY_ENVELOPE_CODE:
        return _CLASS_BY_ENVELOPE_CODE[code]
    if isinstance(code, str) and (status, code) in _CLASS_BY_STATUS_AND_CODE:
        return _CLASS_BY_STATUS_AND_CODE[status, code]
    lowered = message.lower()
    for expected_status, fragment, cls in _CLASS_BY_MESSAGE:
        if status == expected_status and fragment in lowered:
            return cls
    if isinstance(code, str) and code in _CLASS_BY_UNIFIED_CODE:
        return _CLASS_BY_UNIFIED_CODE[code]
    if status == 403 and code in (403, "forbidden"):
        return SparkRayMissingCapabilityError
    if status == 503 and pricing:
        return SparkRayPricingUnavailableError
    if status in _CLASS_BY_STATUS:
        return _CLASS_BY_STATUS[status]
    if status >= 500:
        return SparkRayServerError
    return SparkRayApiError


def _is_transient(error: BaseException) -> bool:
    """Whether resending the same request may succeed: network failures, 429 and 5xx."""
    if isinstance(error, SparkRayConcurrencyLimitError):
        return False
    if isinstance(error, SparkRayConnectionError | SparkRayTimeoutError):
        return True
    return isinstance(error, SparkRayApiError) and error.status in RETRYABLE_HTTP


# ── Recovering a paid create ──────────────────────────────────────────────


class _CreateOutcome:
    """What is known about one paid create across its attempts.

    An attempt may have created the task from the moment it is sent until a definite answer
    arrives, and a later definite refusal (a 429, a 401) says nothing about an earlier attempt.
    """

    def __init__(self, *, batch: bool = False) -> None:
        self.batch = batch  # a row of run_batch, which settles its own key
        self.unknown = False
        self.task_id: str | None = None
        self.attempts = 0
        self._earlier = False

    def sending(self) -> None:
        self.attempts += 1
        self._earlier = self.unknown
        self.unknown = True

    def answered(self, status: int, headers: Mapping[str, str]) -> None:
        # Only a 2xx may name the task: the server also sets the header on a 503 that refused the
        # task and charged nothing.
        self.task_id = _header(headers, TASK_ID_HEADER) if 200 <= status < 300 else None
        if status == 413:
            self.unknown = False  # every attempt sent the same body, so none was accepted
        elif 400 <= status < 500 and status != 408:
            self.unknown = self._earlier


def _attach(error: BaseException, advice: str = "", **fields: object) -> None:
    """Add recovery details to an error without changing what it is.

    The advice extends the message of this package's own errors. Any other exception (a
    cancellation, KeyboardInterrupt) keeps its arguments and carries the advice as a note.
    """
    with contextlib.suppress(AttributeError, TypeError):  # an exception that takes no attributes
        for name, value in fields.items():
            setattr(error, name, value)
    if not advice:
        return
    if isinstance(error, SparkRayError) and error.args and isinstance(error.args[0], str):
        text = f"{error.args[0].rstrip('.')}. {advice}"
        error.args = (text, *error.args[1:])
        if isinstance(error, SparkRayApiError):
            error.message = text
    else:
        error.add_note(advice)


def _attach_create(error: BaseException, key: str, outcome: _CreateOutcome) -> None:
    """Details of a create that did not return a task."""
    if outcome.task_id:
        _attach_accepted(error, key, outcome.task_id)
        return
    advice = (
        "The task may have been created. Send the identical request again (same input and "
        f"expected_cost) with idempotency_key={key!r}: an existing task is returned instead of a "
        "second paid one"
    ) if outcome.unknown else ""
    if outcome.unknown and isinstance(error, SparkRayPriceChangedError):
        advice = _attach_unsettled_price(error, key, batch=outcome.batch)
    elif outcome.unknown and isinstance(
        error, SparkRayIdempotencyConflictError | SparkRayModelUnavailableError
    ):
        # The same request is refused again, so it cannot bring back what the lost attempt created.
        advice = error._recovery = (
            "An earlier attempt got no answer and may have created the task. Wait a minute, then "
            "look for it with list_tasks: sending this request again does not return it"
        ) + ("" if outcome.batch else (
            ". Only if there is no task: send a request that can be accepted, with a new key"
        ))
    _attach(error, advice, idempotency_key=key, task_id=None, outcome_unknown=outcome.unknown)


def _attach_unsettled_price(
    error: SparkRayPriceChangedError, key: str, *, batch: bool
) -> str:
    """Advice for a price change that leaves an earlier unanswered attempt open.

    The server looks the key up, then asks for the price. An attempt that is still on its way can be
    accepted at the old price in between.
    """
    error._recovery = (
        "An earlier attempt got no answer and may have created the task. Wait a minute, then pass "
        "these rows as resume=: the identical request is sent once more and returns an existing "
        "task. Only if there is no task, the resume after that creates one at the new price. Do "
        "not create the row's task yourself"
    ) if batch else (
        "An earlier attempt got no answer and may have created the task. Wait a minute, then send "
        "the identical request once more (same input and expected_cost) with "
        f"idempotency_key={key!r}, or look for the task with list_tasks. Only if there is no task: "
        "quote again, confirm the new amount and create with a new key"
    )
    return error._recovery


# Reasons of a rewrite that ended without a charge. Its key stays taken all the same.
_REWRITE_FAILED_REASONS = frozenset({"ENHANCEMENT_FAILED", "CONTENT_REJECTED"})


def _attach_rewrite(error: BaseException, key: str, outcome: _CreateOutcome) -> None:
    """Details of a paid prompt rewrite that returned nothing.

    Unlike a create, the same key only finds a rewrite that finished. One that is still running,
    or that ended without a charge, answers 409. So does the key of another rewrite, and then the
    error says so itself.
    """
    reason = getattr(error, "reason", None)
    other = isinstance(error, SparkRayIdempotencyConflictError)
    conflict = isinstance(error, SparkRayConflictError) and not other
    unknown = conflict or (
        outcome.unknown
        and not other
        and reason not in _REWRITE_FAILED_REASONS
        and reason != "ENHANCEMENT_UNAVAILABLE"  # refused before anything was reserved
    )
    later = (
        "the first request is still running or ended without a charge: wait two minutes and send "
        "it again, and use a new key only if the answer is the same"
    )
    if conflict:
        advice = f"This means that {later}"
    elif unknown:
        advice = (
            "The rewrite may have finished and been charged. Send the identical request again with "
            f"idempotency_key={key!r}: a finished rewrite is returned without a second charge. If "
            f"that answers 409, {later}"
        )
    elif reason in _REWRITE_FAILED_REASONS:
        advice = "This key cannot be used again: send the next request with a new one"
    else:
        advice = ""
    _attach(error, advice, idempotency_key=key, task_id=None, outcome_unknown=unknown)
    if advice and isinstance(error, SparkRayApiError):
        error._recovery = advice


def _attach_accepted(error: BaseException, key: str | None, task_id: str) -> None:
    """Details of any error raised once the task exists."""
    # These two already say what became of the task.
    told = isinstance(error, SparkRayTaskFailedError | SparkRayWaitTimeoutError)
    advice = "" if told else (
        f"Task {task_id} was created and is billed normally. Get its result with "
        f"wait_for_terminal({task_id!r}); do not submit it again"
    )
    _attach(error, advice, idempotency_key=key, task_id=task_id, outcome_unknown=False)


# ── Money and the spend guard ─────────────────────────────────────────────


def parse_usd(value: object) -> Decimal | None:
    """A USD amount as a Decimal, or None when it is missing or not a finite decimal.

    Accepts decimal strings (what the API sends), ``Decimal`` and ``int``. A binary float is not a
    price and is refused, as are booleans, empty strings, ``NaN`` and infinities.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        amount = value
    elif isinstance(value, int):
        amount = Decimal(value)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            amount = Decimal(text)
        except InvalidOperation:
            return None
    else:
        return None
    return amount if amount.is_finite() else None


def _usd_text(amount: Decimal) -> str:
    return format(amount, "f")


def _positive_usd(value: UsdAmount, label: str) -> Decimal:
    """A caller-supplied positive USD amount. A float is read through its shortest repr, so 0.25
    means exactly 0.25; prefer strings."""
    if isinstance(value, float):
        value = repr(value)
    amount = parse_usd(value)
    if amount is None or amount <= 0:
        raise ValueError(f"{label} must be a positive decimal USD amount, got {value!r}")
    return amount


@dataclass(frozen=True)
class QuoteCheck:
    """A quote that passed the spend guard.

    ``expected_cost`` is the quoted amount exactly as the server sent it; a guarded create sends
    it as ``expectedCost`` so the server refuses (409) rather than reserving more.
    """

    amount_usd: Decimal
    worst_case_usd: Decimal
    expected_cost: str
    max_cost_usd: Decimal | None
    quote: Mapping[str, Any]


def check_quote(
    quote: Mapping[str, Any], max_cost_usd: UsdAmount | None = None
) -> QuoteCheck:
    """Apply the spend guard to a quote; raise unless it is safe to create the task.

    1. The quote is usable only when ``amountUsd`` (or, when that is absent, ``amount``) parses as
       a decimal greater than zero. Otherwise SparkRayQuoteUnusableError: no price, no task.
    2. The worst case is ``max(amountUsd, maxAmountUsd)`` when ``maxAmountUsd`` parses, else
       ``amountUsd``.
    3. With a ceiling, a worst case above it raises SparkRayBudgetExceededError.
    """
    ceiling = None if max_cost_usd is None else _positive_usd(max_cost_usd, "max_cost_usd")
    if not isinstance(quote, Mapping):
        raise SparkRayQuoteUnusableError("the quote is not an object; refusing to spend")
    raw = quote.get("amountUsd")
    if raw is None or raw == "":
        raw = quote.get("amount")
    amount = parse_usd(raw)
    if amount is None:
        raise SparkRayQuoteUnusableError(
            f"the quote carries no usable amount ({raw!r}); refusing to spend", quote=quote
        )
    if amount <= 0:
        raise SparkRayQuoteUnusableError(
            f"the quoted amount {raw!r} is not above zero; refusing to spend", quote=quote
        )
    worst = amount
    ceiling_amount = parse_usd(quote.get("maxAmountUsd"))
    if ceiling_amount is not None and ceiling_amount > worst:
        worst = ceiling_amount
    if ceiling is not None and worst > ceiling:
        raise SparkRayBudgetExceededError(
            f"the worst case of {_usd_text(worst)} USD is above max_cost_usd "
            f"{_usd_text(ceiling)} USD; nothing was created",
            quote=quote,
            worst_case_usd=worst,
            max_cost_usd=ceiling,
        )
    expected = raw.strip() if isinstance(raw, str) else _usd_text(amount)
    return QuoteCheck(
        amount_usd=amount,
        worst_case_usd=worst,
        expected_cost=expected,
        max_cost_usd=ceiling,
        quote=quote,
    )


# ── Small helpers ─────────────────────────────────────────────────────────


def _read_capped(stream: Any, limit: int = MAX_RESPONSE_BYTES) -> bytes:
    """Read at most ``limit`` bytes, raising instead of reading on forever.

    ``read()`` takes whatever the other end cares to send. A broken intermediary can emit bytes
    until the process runs out of memory, and nothing along the way raises anything. The ceiling
    is a local engineering number, not part of the contract.
    """
    chunks: list[bytes] = []
    read = 0
    while True:
        chunk = stream.read(_READ_CHUNK)
        if not chunk:
            break
        read += len(chunk)
        if read > limit:
            raise SparkRayApiError(
                f"response body exceeded the local {limit}-byte ceiling; "
                "refusing to buffer an unbounded response"
            )
        chunks.append(chunk)
    return b"".join(chunks)


def _read_gzip_capped(stream: Any, limit: int = MAX_RESPONSE_BYTES) -> bytes:
    """Decompress a gzip response incrementally, enforcing ``limit`` on both compressed and
    decompressed bytes so a zip bomb cannot exhaust memory."""
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    chunks: list[bytes] = []
    compressed_read = 0
    decompressed_read = 0
    while True:
        chunk = stream.read(_READ_CHUNK)
        if not chunk:
            break
        compressed_read += len(chunk)
        if compressed_read > limit:
            raise SparkRayApiError(
                f"response body exceeded the local {limit}-byte ceiling; "
                "refusing to buffer an unbounded response"
            )
        remaining = limit - decompressed_read
        try:
            out = decompressor.decompress(chunk, remaining + 1)
        except zlib.error as error:
            raise SparkRayApiError(f"failed to decode gzip response body: {error}") from error
        decompressed_read += len(out)
        if decompressed_read > limit or decompressor.unconsumed_tail:
            raise SparkRayApiError(
                f"response body exceeded the local {limit}-byte ceiling; "
                "refusing to buffer an unbounded response"
            )
        if out:
            chunks.append(out)
    if compressed_read == 0:
        return b""
    remaining = limit - decompressed_read
    try:
        tail = decompressor.flush(remaining + 1)
    except zlib.error as error:
        raise SparkRayApiError(f"failed to decode gzip response body: {error}") from error
    if decompressed_read + len(tail) > limit:
        raise SparkRayApiError(
            f"response body exceeded the local {limit}-byte ceiling; "
            "refusing to buffer an unbounded response"
        )
    if not decompressor.eof:
        raise SparkRayApiError("gzip response body was truncated")
    if tail:
        chunks.append(tail)
    return b"".join(chunks)


def _read_http_response_body(
    response: http.client.HTTPResponse,
    headers: Mapping[str, str],
    *,
    method: str,
    limit: int = MAX_RESPONSE_BYTES,
) -> bytes:
    if method.upper() == "HEAD" or response.status in (204, 304):
        response.read()
        return b""
    encoding = (_header(headers, "Content-Encoding") or "").strip().lower()
    if encoding in {"gzip", "x-gzip"}:
        try:
            return _read_gzip_capped(response, limit=limit)
        except SparkRayApiError:
            # On non-2xx gateway errors (e.g. a broken 502/503 claiming gzip), preserve the HTTP
            # status so callers and wait loops still classify it as a retryable server error.
            if not 200 <= response.status < 300:
                return b""
            raise
    return _read_capped(response, limit=limit)


def _format_host_header(host: str, port: int, scheme: str) -> str:
    formatted = f"[{host}]" if ":" in host else host
    default_port = 443 if scheme == "https" else 80
    return formatted if port == default_port else f"{formatted}:{port}"


def _proxy_scheme(proxy_url: str) -> str:
    raw = proxy_url.strip()
    if "://" not in raw:
        return "http"
    return urllib.parse.urlsplit(raw).scheme.lower()


def _resolve_proxy(scheme: str, host: str, port: int) -> str | None:
    """Resolve HTTP(S)_PROXY while honouring NO_PROXY and platform proxy settings."""
    host_port = f"{host}:{port}"
    env_proxies = urllib.request.getproxies_environment()
    bypass_env = getattr(urllib.request, "proxy_bypass_environment", None)
    if callable(bypass_env) and (
        bypass_env(host_port, env_proxies) or bypass_env(host, env_proxies)
    ):
        return None
    # Explicit empty env var disables proxy for that scheme (matches curl/requests/urllib).
    for env_name in (f"{scheme}_proxy", f"{scheme.upper()}_PROXY"):
        if env_name in os.environ and not os.environ[env_name].strip():
            return None
    explicit = env_proxies.get(scheme)
    if explicit:
        return explicit
    # Baseline urllib ignores ALL_PROXY (e.g. ALL_PROXY=socks5://...) and connects directly.
    # Only fall back to ALL_PROXY when it specifies an HTTP or HTTPS proxy.
    all_proxy = env_proxies.get("all")
    if all_proxy and _proxy_scheme(all_proxy) in {"http", "https"}:
        return all_proxy
    if any(key in env_proxies for key in ("http", "https")):
        return None
    # Pass bare host (without :port) so macOS sysconf wildcard bypass rules (*.example.com) match.
    if urllib.request.proxy_bypass(host):
        return None
    sys_proxies = urllib.request.getproxies()
    sys_proxy = sys_proxies.get(scheme)
    if sys_proxy and _proxy_scheme(sys_proxy) in {"http", "https"}:
        return sys_proxy
    return None


def _parse_proxy_url(proxy_url: str) -> tuple[str, str, int, str | None]:
    raw = proxy_url.strip()
    if "://" not in raw:
        raw = f"http://{raw}"
    parsed = urllib.parse.urlsplit(raw)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        raise SparkRayConnectionError(
            f"unsupported proxy scheme {scheme!r}; only HTTP and HTTPS proxies are supported"
        )
    if not parsed.hostname:
        raise SparkRayConnectionError("invalid proxy URL: missing host")
    port = parsed.port or (443 if scheme == "https" else 80)
    auth: str | None = None
    if parsed.username is not None:
        user = urllib.parse.unquote(parsed.username)
        password = urllib.parse.unquote(parsed.password or "")
        token = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
        auth = f"Basic {token}"
    return scheme, parsed.hostname, port, auth


def _is_connection_usable(conn: http.client.HTTPConnection) -> bool:
    """Return False when a pooled socket has already closed or has unexpected buffered bytes."""
    sock = conn.sock
    if sock is None:
        return False
    try:
        if isinstance(sock, ssl.SSLSocket) and sock.pending() > 0:
            return False
        readable, _, errored = select.select([sock], [], [sock], 0.0)
        if readable or errored:
            return False
    except (OSError, ValueError):
        return False
    return True


_IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "DELETE", "PUT", "OPTIONS"})
_STALE_CONN_ERRORS = (
    http.client.RemoteDisconnected,
    http.client.BadStatusLine,
    http.client.CannotSendRequest,
    http.client.ResponseNotReady,
    BrokenPipeError,
    ConnectionResetError,
)


class _ConnectionPool:
    """Thread-safe stdlib HTTP/1.1 persistent connection pool using ``http.client``.

    Preserves HTTP_PROXY / HTTPS_PROXY / NO_PROXY (using ``set_tunnel`` for HTTPS through an HTTP
    proxy), SSL verification via a shared SSLContext, gzip responses with a decompressed size cap,
    streaming file uploads, and automatic 1x reconnect when a pooled keep-alive socket goes stale.
    """

    def __init__(
        self,
        *,
        ssl_context: ssl.SSLContext | None = None,
        max_idle_per_host: int = DEFAULT_POOL_MAX_IDLE_PER_HOST,
        idle_timeout_seconds: float = DEFAULT_POOL_IDLE_TIMEOUT_SECONDS,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._ssl_context = ssl_context or ssl.create_default_context()
        self._max_idle_per_host = max(1, max_idle_per_host)
        self._idle_timeout_seconds = max(1.0, idle_timeout_seconds)
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._idle: dict[
            tuple[str, str, int, str | None], deque[tuple[http.client.HTTPConnection, float]]
        ] = {}
        self._closed = False
        self._pid = os.getpid()

    def _reset_if_forked_locked(self) -> list[http.client.HTTPConnection]:
        current_pid = os.getpid()
        if current_pid == self._pid:
            return []
        self._pid = current_pid
        inherited = [conn for bucket in self._idle.values() for conn, _ in bucket]
        self._idle.clear()
        return inherited

    def _new_connection(
        self,
        scheme: str,
        host: str,
        port: int,
        proxy_url: str | None,
        timeout: float,
    ) -> http.client.HTTPConnection:
        if proxy_url is not None:
            proxy_scheme, proxy_host, proxy_port, proxy_auth = _parse_proxy_url(proxy_url)
            if scheme == "https":
                conn: http.client.HTTPConnection = http.client.HTTPSConnection(
                    proxy_host,
                    proxy_port,
                    timeout=timeout,
                    context=self._ssl_context,
                )
                tunnel_headers = {"Proxy-Authorization": proxy_auth} if proxy_auth else None
                conn.set_tunnel(host, port, headers=tunnel_headers)
                return conn
            if proxy_scheme == "https":
                return http.client.HTTPSConnection(
                    proxy_host,
                    proxy_port,
                    timeout=timeout,
                    context=self._ssl_context,
                )
            return http.client.HTTPConnection(proxy_host, proxy_port, timeout=timeout)
        if scheme == "https":
            return http.client.HTTPSConnection(
                host, port, timeout=timeout, context=self._ssl_context
            )
        return http.client.HTTPConnection(host, port, timeout=timeout)

    def _checkout(
        self,
        scheme: str,
        host: str,
        port: int,
        proxy_url: str | None,
        timeout: float,
    ) -> tuple[http.client.HTTPConnection, bool]:
        key = (scheme, host, port, proxy_url)
        now = self._monotonic()
        stale: list[http.client.HTTPConnection] = []
        chosen: http.client.HTTPConnection | None = None
        with self._lock:
            stale.extend(self._reset_if_forked_locked())
            bucket = self._idle.get(key)
            if bucket:
                while bucket:
                    conn, stored_at = bucket.pop()
                    if now - stored_at > self._idle_timeout_seconds or not _is_connection_usable(
                        conn
                    ):
                        stale.append(conn)
                        continue
                    chosen = conn
                    break
                if not bucket:
                    self._idle.pop(key, None)
        for conn in stale:
            self._close_quietly(conn)
        if chosen is not None:
            chosen.timeout = timeout
            if chosen.sock is not None:
                chosen.sock.settimeout(timeout)
            return chosen, True
        return self._new_connection(scheme, host, port, proxy_url, timeout), False

    def _checkin(
        self,
        key: tuple[str, str, int, str | None],
        conn: http.client.HTTPConnection,
    ) -> None:
        to_close: list[http.client.HTTPConnection] = []
        with self._lock:
            to_close.extend(self._reset_if_forked_locked())
            if self._closed or conn.sock is None:
                to_close.append(conn)
            else:
                bucket = self._idle.setdefault(key, deque())
                if len(bucket) >= self._max_idle_per_host:
                    evicted, _ = bucket.popleft()
                    to_close.append(evicted)
                bucket.append((conn, self._monotonic()))
        for dead in to_close:
            self._close_quietly(dead)

    @staticmethod
    def _close_quietly(conn: http.client.HTTPConnection) -> None:
        with contextlib.suppress(OSError):
            conn.close()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            buckets = list(self._idle.values())
            self._idle.clear()
        for bucket in buckets:
            for conn, _ in bucket:
                self._close_quietly(conn)

    def _send_and_read(
        self,
        conn: http.client.HTTPConnection,
        *,
        method: str,
        target: str,
        host_header: str,
        headers: Mapping[str, str],
        body: bytes | None,
        body_stream: IO[bytes] | None,
        content_length: int | None,
        accept_gzip: bool,
        use_proxy_form: bool,
        proxy_auth: str | None,
    ) -> tuple[int, dict[str, str], bytes, bool]:
        has_host = _header(headers, "Host") is not None
        skip_host = has_host or use_proxy_form
        conn.putrequest(method, target, skip_host=skip_host, skip_accept_encoding=True)
        if use_proxy_form and not has_host:
            conn.putheader("Host", host_header)
        for name, value in headers.items():
            conn.putheader(name, value)
        if body_stream is not None:
            if _header(headers, "Content-Length") is None and content_length is not None:
                conn.putheader("Content-Length", str(content_length))
        elif body is not None:
            if _header(headers, "Content-Length") is None:
                conn.putheader("Content-Length", str(len(body)))
        elif (
            method.upper() in {"POST", "PUT", "PATCH"}
            and _header(headers, "Content-Length") is None
        ):
            conn.putheader("Content-Length", "0")
        if accept_gzip and _header(headers, "Accept-Encoding") is None:
            conn.putheader("Accept-Encoding", "gzip")
        if use_proxy_form and proxy_auth and _header(headers, "Proxy-Authorization") is None:
            conn.putheader("Proxy-Authorization", proxy_auth)
        conn.endheaders()

        if body is not None:
            conn.send(body)
        elif body_stream is not None:
            sent = 0
            while True:
                chunk = body_stream.read(_READ_CHUNK)
                if not chunk:
                    break
                sent += len(chunk)
                if content_length is not None and sent > content_length:
                    raise SparkRayUploadError(
                        f"file grew past the declared {content_length} bytes while uploading"
                    )
                conn.send(chunk)
            if content_length is not None and sent != content_length:
                raise SparkRayUploadError(
                    f"file shrank from {content_length} to {sent} bytes while uploading"
                )

        response = conn.getresponse()
        try:
            response_headers = dict(response.headers.items())
            raw = _read_http_response_body(
                response, response_headers, method=method, limit=MAX_RESPONSE_BYTES
            )
            reusable = (not response.will_close) and (conn.sock is not None) and response.isclosed()
            return response.status, response_headers, raw, reusable
        finally:
            response.close()

    def request(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | None,
        timeout: float,
        *,
        body_stream: IO[bytes] | None = None,
        content_length: int | None = None,
        accept_gzip: bool = False,
        idempotent: bool | None = None,
        on_resend: Callable[[], None] | None = None,
    ) -> TransportResult:
        parsed = urllib.parse.urlsplit(url)
        scheme = parsed.scheme.lower()
        if scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError(f"unsupported URL: {url!r}")
        host = parsed.hostname
        port = parsed.port or (443 if scheme == "https" else 80)
        host_header = _format_host_header(host, port, scheme)
        path_and_query = parsed.path or "/"
        if parsed.query:
            path_and_query = f"{path_and_query}?{parsed.query}"

        proxy_url = _resolve_proxy(scheme, host, port)
        use_proxy_form = proxy_url is not None and scheme == "http"
        proxy_auth: str | None = None
        if use_proxy_form and proxy_url is not None:
            _, _, _, proxy_auth = _parse_proxy_url(proxy_url)
            target = f"http://{host_header}{path_and_query}"
        else:
            target = path_and_query

        can_retry_stale = (
            idempotent
            if idempotent is not None
            else (
                method.upper() in _IDEMPOTENT_METHODS
                or _header(headers, "Idempotency-Key") is not None
            )
        )
        key = (scheme, host, port, proxy_url)
        stream_start: int | None = None
        if body_stream is not None and body_stream.seekable():
            stream_start = body_stream.tell()

        for attempt in range(2):
            if attempt == 0:
                conn, reused = self._checkout(scheme, host, port, proxy_url, timeout)
            else:
                conn, reused = self._new_connection(scheme, host, port, proxy_url, timeout), False
            try:
                status, response_headers, raw, reusable = self._send_and_read(
                    conn,
                    method=method,
                    target=target,
                    host_header=host_header,
                    headers=headers,
                    body=body,
                    body_stream=body_stream,
                    content_length=content_length,
                    accept_gzip=accept_gzip,
                    use_proxy_form=use_proxy_form,
                    proxy_auth=proxy_auth,
                )
            except _STALE_CONN_ERRORS:
                self._close_quietly(conn)
                if reused and attempt == 0 and can_retry_stale:
                    if body_stream is not None:
                        if stream_start is None:
                            raise
                        body_stream.seek(stream_start)
                    if on_resend is not None:
                        on_resend()
                    continue
                raise
            except BaseException:
                self._close_quietly(conn)
                raise

            if reusable:
                self._checkin(key, conn)
            else:
                self._close_quietly(conn)
            return status, response_headers, raw
        raise AssertionError("connection pool loop exited unexpectedly")

    def open_stream(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | None,
        timeout: float,
    ) -> StreamTransportResult:
        """Open a streaming HTTP response respecting proxy and SSL settings."""
        parsed = urllib.parse.urlsplit(url)
        scheme = parsed.scheme.lower()
        if scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError(f"unsupported URL: {url!r}")
        host = parsed.hostname
        port = parsed.port or (443 if scheme == "https" else 80)
        host_header = _format_host_header(host, port, scheme)
        path_and_query = parsed.path or "/"
        if parsed.query:
            path_and_query = f"{path_and_query}?{parsed.query}"
        proxy_url = _resolve_proxy(scheme, host, port)
        use_proxy_form = proxy_url is not None and scheme == "http"
        proxy_auth: str | None = None
        if use_proxy_form and proxy_url is not None:
            _, _, _, proxy_auth = _parse_proxy_url(proxy_url)
            target = f"http://{host_header}{path_and_query}"
        else:
            target = path_and_query

        conn = self._new_connection(scheme, host, port, proxy_url, timeout)
        try:
            has_host = _header(headers, "Host") is not None
            skip_host = has_host or use_proxy_form
            conn.putrequest(method, target, skip_host=skip_host, skip_accept_encoding=True)
            if use_proxy_form and not has_host:
                conn.putheader("Host", host_header)
            for name, value in headers.items():
                conn.putheader(name, value)
            if body is not None and _header(headers, "Content-Length") is None:
                conn.putheader("Content-Length", str(len(body)))
            if use_proxy_form and proxy_auth and _header(headers, "Proxy-Authorization") is None:
                conn.putheader("Proxy-Authorization", proxy_auth)
            conn.endheaders()
            if body is not None:
                conn.send(body)
            response = conn.getresponse()
        except BaseException:
            self._close_quietly(conn)
            raise

        response_headers = dict(response.headers.items())

        def lines() -> Iterator[bytes]:
            try:
                while True:
                    line = response.readline(MAX_RESPONSE_BYTES + 1)
                    if not line:
                        return
                    yield line
            finally:
                response.close()
                self._close_quietly(conn)

        return response.status, response_headers, lines()

    def download_to(self, url: str, output: IO[bytes], timeout: float) -> None:
        """Stream a media download to ``output`` without buffering in RAM or adding API auth."""
        current_url = url
        for _ in range(6):
            parsed = urllib.parse.urlsplit(current_url)
            scheme = parsed.scheme.lower()
            if scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
                raise ValueError("expected an HTTPS download URL")
            host = parsed.hostname
            port = parsed.port or 443
            path_and_query = parsed.path or "/"
            if parsed.query:
                path_and_query = f"{path_and_query}?{parsed.query}"
            proxy_url = _resolve_proxy(scheme, host, port)
            key = (scheme, host, port, proxy_url)
            conn, reused = self._checkout(scheme, host, port, proxy_url, timeout)
            try:
                conn.putrequest("GET", path_and_query, skip_accept_encoding=True)
                conn.putheader("User-Agent", _user_agent())
                conn.endheaders()
                response = conn.getresponse()
            except _STALE_CONN_ERRORS:
                self._close_quietly(conn)
                if reused:
                    conn = self._new_connection(scheme, host, port, proxy_url, timeout)
                    try:
                        conn.putrequest("GET", path_and_query, skip_accept_encoding=True)
                        conn.putheader("User-Agent", _user_agent())
                        conn.endheaders()
                        response = conn.getresponse()
                    except BaseException:
                        self._close_quietly(conn)
                        raise
                else:
                    raise
            except BaseException:
                self._close_quietly(conn)
                raise

            try:
                if response.status in (301, 302, 303, 307, 308):
                    location = _header(dict(response.headers.items()), "Location")
                    response.read()
                    reusable = not response.will_close and conn.sock is not None
                    response.close()
                    if reusable:
                        self._checkin(key, conn)
                    else:
                        self._close_quietly(conn)
                    if not location:
                        raise OSError(
                            f"download redirect without Location (HTTP {response.status})"
                        )
                    current_url = urllib.parse.urljoin(current_url, location)
                    continue
                if not 200 <= response.status < 300:
                    status = response.status
                    response.close()
                    self._close_quietly(conn)
                    raise OSError(f"download failed (HTTP {status})")
                shutil.copyfileobj(response, output, _READ_CHUNK)
                reusable = (
                    (not response.will_close) and (conn.sock is not None) and response.isclosed()
                )
            except BaseException:
                response.close()
                self._close_quietly(conn)
                raise
            response.close()
            if reusable:
                self._checkin(key, conn)
            else:
                self._close_quietly(conn)
            return
        raise OSError("download exceeded redirect limit")


def _urllib_transport(
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
    timeout: float,
) -> TransportResult:
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, dict(response.headers.items()), _read_capped(response)
    except urllib.error.HTTPError as error:
        try:
            return error.code, dict(error.headers.items()), _read_capped(error)
        finally:
            error.close()


def _urllib_stream_transport(
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
    timeout: float,
) -> StreamTransportResult:
    """Open a streaming response. The body is yielded line by line and closed when exhausted."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    try:
        response = urllib.request.urlopen(request, timeout=timeout)
    except urllib.error.HTTPError as error:
        try:
            return error.code, dict(error.headers.items()), iter([_read_capped(error)])
        finally:
            error.close()

    def lines() -> Iterator[bytes]:
        try:
            while True:
                line = response.readline(MAX_RESPONSE_BYTES + 1)
                if not line:
                    return
                yield line
        finally:
            response.close()

    return response.status, dict(response.headers.items()), lines()


_DEFAULT_URLLIB_TRANSPORT = _urllib_transport
_DEFAULT_URLLIB_STREAM_TRANSPORT = _urllib_stream_transport


def is_terminal(task: Mapping[str, Any]) -> bool:
    """Whether this task has reached a terminal state and will not change again.

    Terminal and "files downloadable" are separate facts: a terminal task's outputs may already be
    purged or expired, so check ``output`` / ``contentState`` as well.
    """
    return task.get("state") in TERMINAL_STATES


def is_review_pending(task: Mapping[str, Any]) -> bool:
    """Whether the submission is still being verified.

    The task exists: keep its ID and keep polling. This is not a failure, and resubmitting would
    create a second task.
    """
    if task.get("pendingVerification") is True:
        return True
    return task.get("errorCode") == "review_pending" and task.get("state") not in TERMINAL_STATES


def _header(headers: Mapping[str, str], name: str) -> str | None:
    """Look up a header without regard to case; HTTP header names are case-insensitive."""
    lowered = name.lower()
    for key, value in headers.items():
        if key.lower() == lowered:
            return value
    return None


def _request_id(headers: Mapping[str, str], body_value: object = None) -> str:
    for name in REQUEST_ID_HEADERS:
        value = _header(headers, name)
        if value:
            return value
    return body_value if isinstance(body_value, str) else ""


def _normalise_base_url(value: str, label: str = "base_url") -> str:
    """Validate a base URL and reduce it to the API origin.

    Plain http would send the Bearer key in the clear, so it is allowed only for loopback
    development. A trailing ``/api/v1`` or ``/v1`` (the shape of older base URLs) is dropped,
    because the client adds the right prefix to every call.
    """
    parsed = urllib.parse.urlparse(value)
    if not parsed.scheme or not parsed.netloc:
        raise ValueError(f"{label} must be an absolute URL")
    host = parsed.hostname or ""
    loopback = host in {"localhost", "::1"} or host.startswith("127.")
    if parsed.scheme != "https" and not (parsed.scheme == "http" and loopback):
        raise ValueError(
            f"{label} must use HTTPS; HTTP is allowed only for loopback development"
        )
    if parsed.username or parsed.password:
        raise ValueError(f"{label} must not contain credentials")
    if parsed.query or parsed.fragment:
        raise ValueError(f"{label} must not contain a query or fragment")
    trimmed = value.rstrip("/")
    for suffix in (JOBS_PREFIX, "/v1"):
        if trimmed.endswith(suffix):
            return trimmed[: -len(suffix)]
    return trimmed


def _user_agent() -> str:
    """``sparkray-python/<version>``, with a single source for the version.

    Without it urllib sends ``Python-urllib/3.x``, which some edge protection refuses.
    """
    return f"sparkray-python/{__version__}"


def _parse_retry_after(
    value: str | None, *, now: Callable[[], float] | None = None
) -> float | None:
    """Seconds from a Retry-After header (delta-seconds or RFC 9110 HTTP-date), or None."""
    if value is None:
        return None
    trimmed = value.strip()
    if not trimmed:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", trimmed):
        whole = trimmed.split(".", 1)[0].lstrip("0") or "0"
        if len(whole) > 9:
            return _MAX_PARSED_RETRY_AFTER_SECONDS
        return min(_MAX_PARSED_RETRY_AFTER_SECONDS, max(0.0, float(trimmed)))
    try:
        seconds = float(trimmed)
    except ValueError:
        pass
    else:
        if not math.isfinite(seconds):
            return None
        return min(_MAX_PARSED_RETRY_AFTER_SECONDS, max(0.0, seconds))
    try:
        dt = parsedate_to_datetime(trimmed)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    current = time.time() if now is None else now()
    return min(_MAX_PARSED_RETRY_AFTER_SECONDS, max(0.0, dt.timestamp() - current))


def _parse_poll_after_ms(value: str | None) -> float | None:
    """Parse ``X-SparkRay-Poll-After-Ms`` into clamped seconds, or None when absent/invalid."""
    if value is None:
        return None
    trimmed = value.strip()
    if not trimmed:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", trimmed):
        whole = trimmed.split(".", 1)[0].lstrip("0") or "0"
        if len(whole) > 9:
            return POLL_HINT_MAX_SECONDS
    try:
        ms = float(trimmed)
    except ValueError:
        return None
    if not math.isfinite(ms) or ms <= 0:
        return None
    if ms >= POLL_HINT_MAX_SECONDS * 1000.0:
        return POLL_HINT_MAX_SECONDS
    return max(POLL_HINT_MIN_SECONDS, ms / 1000.0)


def _validate_poll_intervals(
    interval: float | None, max_interval: float | None
) -> tuple[float, float, bool, bool]:
    """Validate optional custom poll intervals and return (initial, ceiling, custom flags)."""
    if interval is not None and (
        isinstance(interval, bool)
        or not isinstance(interval, int | float)
        or not math.isfinite(interval)
        or interval <= 0
    ):
        raise ValueError("interval must be a positive finite number of seconds")
    if max_interval is not None and (
        isinstance(max_interval, bool)
        or not isinstance(max_interval, int | float)
        or not math.isfinite(max_interval)
        or max_interval <= 0
    ):
        raise ValueError("max_interval must be a positive finite number of seconds")
    if interval is not None and max_interval is not None and max_interval < interval:
        raise ValueError("max_interval must be at least interval")
    custom_interval = interval is not None
    custom_max = max_interval is not None
    effective_max = (
        float(max_interval)
        if max_interval is not None
        else max(POLL_MAX_SECONDS, float(interval) if interval is not None else POLL_MAX_SECONDS)
    )
    initial = (
        float(interval)
        if interval is not None
        else min(POLL_INITIAL_SECONDS, effective_max)
    )
    return initial, effective_max, custom_interval, custom_max


def _parse_time(value: object) -> float | None:
    """Unix seconds of an RFC 3339 timestamp, or None."""
    if not isinstance(value, str) or not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def output_text(task: Mapping[str, Any]) -> str | None:
    """The text answer of a finished task, or None when it produced files."""
    output = task.get("output")
    if not isinstance(output, Mapping):
        return None
    text = output.get("text")
    return text if isinstance(text, str) else None


def output_transcript(task: Mapping[str, Any]) -> dict[str, Any] | None:
    """The structured transcript of a speech-to-text task, or None.

    Only some transcription models return it, and it is removed with the rest of the output when
    the retention period ends, so None is an ordinary answer: fall back to ``output_text``.
    """
    output = task.get("output")
    if not isinstance(output, Mapping):
        return None
    transcript = output.get("transcript")
    return dict(transcript) if isinstance(transcript, Mapping) else None


def output_assets(task: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The objects of ``output.assets``, or an empty list.

    Returns [] for a text answer, a failed task and a purged one alike. Every key of an asset is
    kept as received.
    """
    output = task.get("output")
    if not isinstance(output, Mapping):
        return []
    assets = output.get("assets")
    if not isinstance(assets, list):
        return []
    return [dict(asset) for asset in assets if isinstance(asset, Mapping)]


def output_urls(task: Mapping[str, Any]) -> list[str]:
    """Every result URL found in ``output``, in order and without duplicates.

    Outputs are model-specific JSON. This looks at ``output.url`` and at the lists commonly used
    for results (OUTPUT_LIST_KEYS), whose items are either URL strings or objects with a ``url``.
    An empty list means no downloadable output: the task produced text, failed, or its outputs
    were purged or expired (see ``contentState``).
    """
    output = task.get("output")
    if not isinstance(output, Mapping):
        return []
    found: list[str] = []

    def add(value: object) -> None:
        if isinstance(value, Mapping):
            value = value.get("url")
        if (
            isinstance(value, str)
            and value.startswith(("https://", "http://"))
            and value not in found
        ):
            found.append(value)

    add(output.get("url"))
    for key in OUTPUT_LIST_KEYS:
        items = output.get(key)
        if isinstance(items, list):
            for item in items:
                add(item)
    return found


def content_type_for_path(path: str) -> str:
    """Upload content type inferred from a file name extension."""
    suffix = os.path.splitext(path)[1].lower()
    content_type = CONTENT_TYPE_BY_SUFFIX.get(suffix)
    if content_type is None:
        raise ValueError(
            f"cannot infer an upload content type from {path!r}; pass content_type explicitly"
        )
    return content_type


def is_asset_error_reason(value: object) -> bool:
    """Whether ``value`` is one of the asset reasons the contract lists today."""
    return isinstance(value, str) and value in ASSET_ERROR_REASONS


def _failure_reason(data: object) -> str | None:
    """The ``reason`` in a failure envelope's ``data`` or in a unified ``error``, or None."""
    if not isinstance(data, Mapping):
        return None
    reason = data.get("reason")
    return reason if isinstance(reason, str) and reason else None


def _require_identifier(value: object, label: str) -> str:
    """Trim a caller-supplied identifier and refuse values that cannot be sent as-is.

    These checks run before any request: an empty id would otherwise address the collection, and a
    line break has no business in a URL or a header.
    """
    if value is None:
        raise ValueError(f"{label} is required")
    if not isinstance(value, str):
        raise ValueError(f"{label} must be a string")
    normalised = value.strip()
    if not normalised:
        raise ValueError(f"{label} is required")
    if "\r" in normalised or "\n" in normalised:
        raise ValueError(f"{label} must not contain line breaks")
    return normalised


def _require_text(value: object, label: str) -> str:
    """A required free-form value (an output key, a URL): present and not blank, sent unchanged."""
    if value is None:
        raise ValueError(f"{label} is required")
    if not isinstance(value, str):
        raise ValueError(f"{label} must be a string")
    if not value.strip():
        raise ValueError(f"{label} must not be blank")
    return value


def _idempotency_key(value: str | None, max_length: int = 255) -> str:
    """The caller's key, or a fresh UUID v4 for a new logical request.

    The server accepts at most 255 characters, and at most 200 on a task retry.
    """
    if value is None:
        return str(uuid.uuid4())
    key = _require_identifier(value, "idempotency_key")
    if len(key) > max_length:
        raise ValueError(f"idempotency_key must be at most {max_length} characters")
    return key


def _bare_asset_id(value: object, label: str = "asset_id") -> str:
    """Accept either the bare id (``ast_...``) or the reference used in model inputs
    (``sparkray://a/ast_...``), so a value copied from either place works."""
    trimmed = _require_identifier(value, label)
    if trimmed.startswith(ASSET_URI_PREFIX):
        return _require_identifier(trimmed[len(ASSET_URI_PREFIX):], label)
    return trimmed


def _asset_path(value: object) -> str:
    return f"{JOBS_PREFIX}/assets/{urllib.parse.quote(_bare_asset_id(value), safe='')}"


def _task_path(task_id: object) -> str:
    return f"/v1/tasks/{urllib.parse.quote(_require_identifier(task_id, 'task_id'), safe='')}"


def _optional_text(value: str | None, label: str) -> str | None:
    """A filter that is either left off (None) or a non-empty string.

    An empty string is not "unset": the caller computed a filter and it came out empty. Dropping it
    silently would hand back the unfiltered list, so it is refused by name.
    """
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{label} must be a string")
    if value == "":
        raise ValueError(f"{label} must not be an empty string; omit it to leave that filter off")
    return value


def _optional_many(value: str | Sequence[str] | None, label: str) -> str | None:
    """A filter that takes one value or several (sent comma-separated)."""
    if value is None or isinstance(value, str):
        return _optional_text(value, label)
    values = [_optional_text(item, label) for item in value]
    joined = ",".join(item for item in values if item)
    if not joined:
        raise ValueError(f"{label} must not be empty; omit it to leave that filter off")
    return joined


def _optional_limit(limit: int | None) -> str | None:
    # Only non-positive values are refused: they are unambiguously a caller error. The upper bound
    # is the server's, so a limit it relaxes later keeps working here.
    if limit is None:
        return None
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise ValueError("limit must be a positive integer")
    return str(limit)


def _with_query(path: str, values: Mapping[str, str | list[str] | None]) -> str:
    """Append the values that are set; a list is sent as a repeated parameter."""
    present = {key: value for key, value in values.items() if value is not None}
    return f"{path}?{urllib.parse.urlencode(present, doseq=True)}" if present else path


def _optional_repeated(value: str | Sequence[str] | None, label: str) -> list[str] | None:
    """A filter that may repeat (``tag=a&tag=b``); every value must be a non-empty string."""
    if value is None:
        return None
    values = [value] if isinstance(value, str) else list(value)
    checked = [_optional_text(item, label) for item in values]
    if not checked:
        raise ValueError(f"{label} must not be empty; omit it to leave that filter off")
    return [item for item in checked if item is not None]


def _task_list_query(
    *,
    from_date: str | None,
    to_date: str | None,
    state: str | Sequence[str] | None,
    model: str | Sequence[str] | None,
    task_id: str | None,
    q: str | None,
    limit: int | None,
    cursor: str | None,
) -> dict[str, str | None]:
    return {
        "from": _optional_text(from_date, "from_date"),
        "to": _optional_text(to_date, "to_date"),
        "state": _optional_many(state, "state"),
        "model": _optional_many(model, "model"),
        "id": _optional_text(task_id, "task_id"),
        "q": _optional_text(q, "q"),
        "limit": _optional_limit(limit),
        "cursor": _optional_text(cursor, "cursor"),
    }


def _next_task_cursor(page: Mapping[str, Any], seen: set[str]) -> str | None:
    """The cursor of the next task page, or None on the last page.

    A cursor that comes back twice would loop forever, so it is refused.
    """
    cursor = page.get("next_cursor")
    if page.get("has_more") is not True or not isinstance(cursor, str) or not cursor:
        return None
    if cursor in seen:
        raise SparkRayApiError("task listing returned a cursor it had already returned", status=200)
    seen.add(cursor)
    return cursor


def _page_items(page: object, key: str) -> list[dict[str, Any]]:
    items = page.get(key) if isinstance(page, Mapping) else None
    return [dict(item) for item in items if isinstance(item, Mapping)] if isinstance(
        items, list
    ) else []


def _normalize_task(record: object) -> dict[str, Any]:
    """One task shape for both surfaces: a dict that always carries ``taskId``."""
    if not isinstance(record, Mapping):
        raise SparkRayApiError("task response was not a JSON object", status=200)
    task = dict(record)
    if not isinstance(task.get("taskId"), str) and isinstance(task.get("id"), str):
        task["taskId"] = task["id"]
    if not isinstance(task.get("taskId"), str) or not task["taskId"]:
        raise SparkRayApiError("task response carried no taskId", status=200)
    return task


def _has_pending_assets(task: Mapping[str, Any]) -> bool:
    """True while a succeeded task still has assets marked pending without a URL."""
    if task.get("state") != "succeeded":
        return False
    return any(
        asset.get("pending") and not asset.get("unavailable") for asset in output_assets(task)
    )


# ── Webhooks ──────────────────────────────────────────────────────────────


def compute_webhook_signature(timestamp: str | int, raw_body: bytes, secret: str) -> str:
    """``v1=<hex>`` of HMAC-SHA256(secret, ``"<timestamp>.<raw body>"``).

    ``raw_body`` must be the exact bytes received. Re-serialising the parsed JSON changes key order
    and whitespace, and the signature no longer matches.
    """
    message = str(timestamp).encode() + b"." + bytes(raw_body)
    digest = hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()
    return f"{WEBHOOK_SIGNATURE_PREFIX}{digest}"


def _signature_candidates(value: str | None) -> list[bytes]:
    if not value:
        return []
    found = []
    for part in value.split(","):
        part = part.strip()
        if part.startswith(WEBHOOK_SIGNATURE_PREFIX):
            found.append(part[len(WEBHOOK_SIGNATURE_PREFIX):].strip().lower().encode())
    return found


def verify_webhook(
    *,
    raw_body: bytes,
    secret: str,
    headers: Mapping[str, str] | None = None,
    signature: str | None = None,
    timestamp: str | int | None = None,
    previous_signature: str | None = None,
    tolerance_seconds: int = WEBHOOK_TOLERANCE_SECONDS,
    now: Callable[[], float] = time.time,
    max_body_bytes: int = WEBHOOK_MAX_BODY_BYTES,
) -> dict[str, Any]:
    """Verify one webhook delivery and return its parsed payload.

    Pass the request ``headers`` (any mapping; names are matched without regard to case), or the
    ``signature``, ``timestamp`` and, during a secret rotation, ``previous_signature`` values
    yourself. The delivery is accepted when either signature header matches ``secret`` (compared in
    constant time) and the timestamp is within ``tolerance_seconds`` of now. The body is parsed only
    after it is authenticated.

    Returns ``{"event", "task_id", "delivery_id", "timestamp", "payload"}``. Deliveries may repeat:
    dedupe on ``delivery_id`` (``X-SparkRay-Delivery``), answer 2xx fast, and re-read the task with
    ``get_task`` for the authoritative record. Raises SparkRayWebhookError otherwise.
    """
    if not isinstance(raw_body, bytes | bytearray | memoryview):
        raise SparkRayWebhookError(
            "invalid_body", "raw_body must be the raw request bytes, before any parsing"
        )
    body = bytes(raw_body)
    if len(body) > max_body_bytes:
        raise SparkRayWebhookError("body_too_large", f"webhook body exceeds {max_body_bytes} bytes")
    if not isinstance(secret, str) or not secret.strip():
        raise SparkRayWebhookError("invalid_secret", "webhook signing secret is required")
    found = headers or {}
    if signature is None:
        signature = _header(found, WEBHOOK_SIGNATURE_HEADER)
    if previous_signature is None:
        previous_signature = _header(found, WEBHOOK_PREVIOUS_SIGNATURE_HEADER)
    if timestamp is None:
        timestamp = _header(found, WEBHOOK_TIMESTAMP_HEADER)
    stamp = str(timestamp).strip() if timestamp is not None else ""
    if not stamp.isdigit():
        raise SparkRayWebhookError("invalid_timestamp", "webhook timestamp must be Unix seconds")
    candidates = _signature_candidates(signature) + _signature_candidates(previous_signature)
    if not candidates:
        raise SparkRayWebhookError(
            "missing_signature", f"no {WEBHOOK_SIGNATURE_PREFIX} signature in the delivery"
        )

    expected = compute_webhook_signature(stamp, body, secret)[len(WEBHOOK_SIGNATURE_PREFIX):]
    # Constant time, and every candidate is compared: a byte-by-byte comparison leaks how much of
    # a forged signature was right.
    matched = False
    for candidate in candidates:
        if hmac.compare_digest(expected.encode(), candidate):
            matched = True
    if not matched:
        raise SparkRayWebhookError("invalid_signature", "webhook signature does not match")

    # Freshness is checked only after the signature: an unauthenticated body should never decide
    # anything, including whether it is too old.
    seconds = int(stamp)
    if abs(now() - seconds) > tolerance_seconds:
        raise SparkRayWebhookError(
            "stale_timestamp", f"webhook timestamp is more than {tolerance_seconds}s from now"
        )
    try:
        payload = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise SparkRayWebhookError("invalid_json", "webhook body is not valid JSON") from error
    if not isinstance(payload, dict):
        raise SparkRayWebhookError("invalid_payload", "webhook body is not a JSON object")
    event = payload.get("event")
    if not isinstance(event, str):
        event = _header(found, WEBHOOK_EVENT_HEADER)
    task_id = payload.get("taskId")
    return {
        "event": event,
        "task_id": task_id if isinstance(task_id, str) else None,
        "delivery_id": _header(found, WEBHOOK_DELIVERY_HEADER),
        "timestamp": seconds,
        "payload": payload,
    }


# ── Streams ───────────────────────────────────────────────────────────────


def _sse_data(lines: Iterable[bytes]) -> Iterator[str]:
    """The ``data`` payload of every server-sent event, in order.

    Multi-line data is joined with newlines; comments and other fields are ignored. Data still
    pending at end of input is yielded too.
    """
    pending: list[str] = []
    buffer = b""
    for chunk in lines:
        buffer += chunk
        if len(buffer) > MAX_RESPONSE_BYTES:
            raise SparkRayStreamError("a stream line exceeded the local size ceiling")
        while True:
            newline = buffer.find(b"\n")
            if newline < 0:
                break
            raw_line, buffer = buffer[:newline], buffer[newline + 1:]
            line = raw_line.rstrip(b"\r").decode("utf-8", errors="replace")
            if line == "":
                if pending:
                    yield "\n".join(pending)
                    pending = []
                continue
            if line.startswith(":"):
                continue
            field, _, value = line.partition(":")
            if field == "data":
                pending.append(value[1:] if value.startswith(" ") else value)
    if buffer:
        line = buffer.rstrip(b"\r").decode("utf-8", errors="replace")
        field, _, value = line.partition(":")
        if field == "data":
            pending.append(value[1:] if value.startswith(" ") else value)
    if pending:
        yield "\n".join(pending)


def _delta_text(chunk: Mapping[str, Any]) -> str:
    choices = chunk.get("choices")
    if not isinstance(choices, list):
        return ""
    parts = []
    for choice in choices:
        delta = choice.get("delta") if isinstance(choice, Mapping) else None
        content = delta.get("content") if isinstance(delta, Mapping) else None
        if isinstance(content, str):
            parts.append(content)
    return "".join(parts)


class SparkRayStream:
    """A running text stream: iterate it for chat-completion chunks (dicts).

    ``text`` accumulates the ``choices[].delta.content`` received so far, ``task_id`` names the
    task, and ``done`` turns true at ``data: [DONE]``. An error event raises SparkRayStreamError;
    an end without ``[DONE]`` raises SparkRayStreamInterruptedError carrying the partial text and
    the task ID. Use it as a context manager, or call ``close()``, to release the connection early.
    """

    def __init__(self, *, headers: Mapping[str, str], lines: Iterable[bytes]) -> None:
        self.task_id = _header(headers, TASK_ID_HEADER)
        self.request_id = _request_id(headers)
        self.text = ""
        self.done = False
        self._closed = False
        self._lines = lines
        self._events = _sse_data(lines)

    def __iter__(self) -> SparkRayStream:
        return self

    def __next__(self) -> dict[str, Any]:
        if self.done or self._closed:
            raise StopIteration
        try:
            data = next(self._events)
        except StopIteration:
            self.close()
            raise SparkRayStreamInterruptedError(
                "the stream ended before [DONE]; the text received so far is in partial_text",
                task_id=self.task_id,
                partial_text=self.text,
            ) from None
        except SparkRayStreamError as error:
            self.close()
            error.task_id, error.partial_text = self.task_id, self.text
            raise
        except (OSError, http.client.HTTPException) as error:
            self.close()
            raise SparkRayStreamInterruptedError(
                f"the stream connection failed: {error}",
                task_id=self.task_id,
                partial_text=self.text,
            ) from error
        if data.strip() == "[DONE]":
            self.done = True
            self.close()
            raise StopIteration
        try:
            chunk = json.loads(data)
        except json.JSONDecodeError as error:
            self.close()
            raise SparkRayStreamError(
                "the stream sent a chunk that is not JSON",
                task_id=self.task_id,
                partial_text=self.text,
            ) from error
        if not isinstance(chunk, dict):
            self.close()
            raise SparkRayStreamError(
                "the stream sent a chunk that is not a JSON object",
                task_id=self.task_id,
                partial_text=self.text,
            )
        failure = chunk.get("error")
        if failure is not None:
            self.close()
            details = failure if isinstance(failure, Mapping) else {}
            message = details.get("message") if details else failure
            raise SparkRayStreamError(
                str(message or "the stream reported an error"),
                task_id=self.task_id,
                partial_text=self.text,
                code=details.get("code") if isinstance(details.get("code"), str | int) else None,
                error_type=details.get("type") if isinstance(details.get("type"), str) else None,
            )
        self.text += _delta_text(chunk)
        return chunk

    def read_text(self) -> str:
        """Consume the rest of the stream and return the whole text."""
        for _ in self:
            pass
        return self.text

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        close = getattr(self._lines, "close", None)
        if callable(close):
            close()

    def __enter__(self) -> SparkRayStream:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


class AssetsUsage(TypedDict):
    count: int
    bytes: int
    full: bool
    maxBytes: int
    limitBytes: int
    maxCount: int
    tier: dict[str, Any]
    usage: dict[str, int]
    limits: dict[str, Any]


class EntityReference(TypedDict):
    id: str
    uri: str
    name: str
    kind: str
    previewUrl: NotRequired[str]
    previewUrlExpiresAt: NotRequired[str]


class AssetEntity(TypedDict):
    id: str
    uri: str
    name: str
    kind: str
    count: int
    assets: list[EntityReference]
    cover: NotRequired[EntityReference | None]
    coverAssetId: NotRequired[str]
    voiceAsset: NotRequired[EntityReference]
    description: NotRequired[str]
    note: NotRequired[str]


class AssetEntityList(TypedDict):
    items: list[AssetEntity]
    nextCursor: NotRequired[str]


class EnhancedPrompt(TypedDict):
    prompt: str
    costUsd: str
    taskId: str
    settled: bool
    replayed: bool


class AsyncSparkRayStream:
    """The async counterpart of SparkRayStream: ``async for chunk in stream``.

    Each read runs in a worker thread, so the event loop never blocks on the socket.
    """

    def __init__(
        self,
        stream: SparkRayStream,
        *,
        _run: Callable[..., Any] | None = None,
    ) -> None:
        self._stream = stream
        self._run = _run or asyncio.to_thread

    @property
    def task_id(self) -> str | None:
        return self._stream.task_id

    @property
    def request_id(self) -> str:
        return self._stream.request_id

    @property
    def text(self) -> str:
        return self._stream.text

    @property
    def done(self) -> bool:
        return self._stream.done

    def __aiter__(self) -> AsyncSparkRayStream:
        return self

    def _next(self) -> dict[str, Any]:
        try:
            return next(self._stream)
        except StopIteration:
            raise StopAsyncIteration from None

    async def __anext__(self) -> dict[str, Any]:
        return await self._run(self._next)

    async def read_text(self) -> str:
        """Consume the rest of the stream and return the whole text."""
        async for _ in self:
            pass
        return self.text

    async def aclose(self) -> None:
        await self._run(self._stream.close)

    async def __aenter__(self) -> AsyncSparkRayStream:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()


# ── Waiting and the guarded run, shared by both clients ───────────────────
#
# The decisions live in generators that yield actions ("get", "sleep", "quote", "create") and
# receive their results. The sync client performs each action directly and the async client awaits
# it, so both make exactly the same decisions.

Action = tuple[Any, ...]
Steps = Generator[Action, Any, dict[str, Any]]


def _drive(steps: Steps, perform: Callable[[Action], Any]) -> dict[str, Any]:
    try:
        action = next(steps)
        while True:
            try:
                result = perform(action)
            except BaseException as error:  # handed to the generator, which decides
                action = steps.throw(error)
            else:
                action = steps.send(result)
    except StopIteration as stop:
        return stop.value  # type: ignore[no-any-return]


async def _drive_async(steps: Steps, perform: Callable[[Action], Any]) -> dict[str, Any]:
    try:
        action = next(steps)
        while True:
            try:
                result = await perform(action)
            except BaseException as error:
                action = steps.throw(error)
            else:
                action = steps.send(result)
    except StopIteration as stop:
        return stop.value  # type: ignore[no-any-return]


class _Core:
    """State and decisions shared by the sync and async clients."""

    request_timeout_seconds: float
    wait_timeout_seconds: float | None
    monotonic: Callable[[], float]
    wall_time: Callable[[], float]
    random_value: Callable[[], float]

    def _jitter(self, seconds: float) -> float:
        return seconds * (0.8 + self.random_value() * 0.4)

    def _hint_jitter(self, seconds: float) -> float:
        return seconds * (0.9 + self.random_value() * 0.2)

    def _retry_after_delay(self, retry_after: float) -> float:
        """Apply positive jitter (+0..20%) so a fleet does not stampede when Retry-After ends."""
        if retry_after <= 0:
            return 0.0
        clamped = min(retry_after, _MAX_PARSED_RETRY_AFTER_SECONDS)
        return clamped * (1.0 + self.random_value() * 0.2)

    def _retry_delay(self, attempt: int, retry_after: float | None = None) -> float:
        exponential = min(RETRY_BASE_SECONDS * (2**attempt), RETRY_CAP_SECONDS)
        if retry_after is not None:
            return max(self._jitter(exponential), self._retry_after_delay(retry_after))
        return self._jitter(exponential)

    def _record_deadline(self, task: Mapping[str, Any], read_at: float) -> float:
        """Monotonic deadline for a wait: the task's deadlineAt plus the grace period."""
        deadline_at = _parse_time(task.get("deadlineAt"))
        if deadline_at is None:
            created_at = _parse_time(task.get("createdAt"))
            if created_at is not None:
                deadline_at = created_at + TASK_DEADLINE_SECONDS
        if deadline_at is None:
            return read_at + WAIT_TIMEOUT_SECONDS
        budget = deadline_at + WAIT_GRACE_SECONDS - self.wall_time()
        # A task already past its deadline is about to expire; give it the grace period anyway
        # rather than abandoning the wait before the first sleep.
        return read_at + max(budget, WAIT_GRACE_SECONDS)

    def _wait_steps(
        self,
        task_id: str,
        timeout_seconds: float | None,
        raise_on_failure: bool,
        *,
        interval: float | None = None,
        max_interval: float | None = None,
    ) -> Steps:
        initial_interval, effective_max, custom_interval, custom_max = _validate_poll_intervals(
            interval, max_interval
        )
        start = self.monotonic()
        budget = timeout_seconds if timeout_seconds is not None else self.wait_timeout_seconds
        deadline: float | None = None if budget is None else start + budget
        current_interval = initial_interval
        last: dict[str, Any] | None = None
        consecutive_errors = 0
        while True:
            effective = deadline if deadline is not None else start + WAIT_TIMEOUT_SECONDS
            remaining = effective - self.monotonic()
            # Too little budget for a meaningful request: stop and raise the timeout that names the
            # task, rather than a request timeout that does not.
            if remaining < 1.0:
                break
            poll_hint: float | None = None
            try:
                # Single non-retried poll: the wait loop itself owns backoff and Retry-After.
                task, poll_hint = yield (
                    "poll", task_id, min(self.request_timeout_seconds, remaining)
                )
            except Exception as error:
                # One failed poll is not the end of the wait: transient errors (network, 429, 5xx)
                # are retried inside the same deadline. Anything else is the caller's to see.
                if not _is_transient(error):
                    raise
                consecutive_errors += 1
                effective = deadline if deadline is not None else start + WAIT_TIMEOUT_SECONDS
                remaining_after = max(0.0, effective - self.monotonic())
                retry_after = getattr(error, "retry_after_seconds", None)
                error_base = min(
                    POLL_ERROR_CAP_SECONDS,
                    POLL_ERROR_BASE_SECONDS * (2 ** (consecutive_errors - 1)),
                )
                error_delay = self._jitter(error_base)
                poll_delay = self._jitter(min(current_interval, effective_max))
                if retry_after is not None:
                    # Never violate Retry-After; if it cannot fit before the deadline, stop waiting.
                    if retry_after > remaining_after - 1.0:
                        break
                    retry_wait = min(
                        self._retry_after_delay(retry_after),
                        max(retry_after, remaining_after - 1.0),
                    )
                    if consecutive_errors >= 2:
                        pause = max(retry_wait, error_delay)
                    elif retry_after > 0:
                        pause = retry_wait
                    else:
                        pause = max(poll_delay, error_delay)
                else:
                    pause = max(poll_delay, error_delay)
                delay = min(pause, remaining_after)
                if delay > 0:
                    yield ("sleep", delay)
                current_interval = min(current_interval * 1.5, effective_max)
                continue
            else:
                consecutive_errors = 0
                last = task
                if deadline is None:
                    deadline = self._record_deadline(task, self.monotonic())
                state = task.get("state")
                if state in TERMINAL_STATES and not _has_pending_assets(task):
                    if raise_on_failure and state in FAILED_STATES:
                        raise SparkRayTaskFailedError(task)
                    return task
                if state not in TERMINAL_STATES and state not in ACTIVE_STATES:
                    raise SparkRayApiError(f"unknown task state: {state!r}", status=200)
            effective = deadline if deadline is not None else start + WAIT_TIMEOUT_SECONDS
            remaining_after = max(0.0, effective - self.monotonic())
            if poll_hint is not None and not custom_interval and not custom_max:
                raw_delay = self._hint_jitter(poll_hint)
            else:
                raw_delay = self._jitter(min(current_interval, effective_max))
            # Avoid a long final blind spot: if sleeping raw_delay would push remaining budget
            # below 1 s while we still have > 2 s left, wake ~1.5 s before the deadline for one
            # final check.
            if remaining_after > 2.0 and raw_delay > remaining_after - 1.5:
                delay = max(0.0, remaining_after - 1.5)
            else:
                delay = min(raw_delay, remaining_after)
            if delay > 0:
                yield ("sleep", delay)
            current_interval = min(current_interval * 1.5, effective_max)
        raise SparkRayWaitTimeoutError(
            f"task {task_id} is not finished yet; it keeps running and is billed normally. "
            f"Resume with wait_for_terminal({task_id!r}); do not resubmit",
            task_id=task_id,
            task=last,
        )

    def _run_steps(
        self,
        *,
        model: str,
        input_data: Mapping[str, Any] | None,
        max_cost_usd: UsdAmount,
        idempotency_key: str | None,
        webhook_url: str | None,
        wait: bool,
        timeout_seconds: float | None,
    ) -> Steps:
        # Everything that can be refused locally is refused before the first request.
        ceiling = _positive_usd(max_cost_usd, "max_cost_usd")
        key = _idempotency_key(idempotency_key)
        _require_identifier(model, "model")
        # A failed quote (503 pricing unavailable, network, malformed) propagates: a guard that
        # cannot be evaluated blocks the spend.
        quote = yield ("quote", {"model": model, "input_data": input_data})
        check = check_quote(quote, ceiling)
        created = yield (
            "create",
            {
                "model": model,
                "input_data": input_data,
                "idempotency_key": key,
                "expected_cost": check.expected_cost,
                "webhook_url": webhook_url,
            },
        )
        if not wait:
            return created  # type: ignore[no-any-return]
        task_id: str = created["taskId"]
        try:
            return (yield from self._wait_steps(task_id, timeout_seconds, True))
        except BaseException as error:
            _attach_accepted(error, key, task_id)
            raise

    def _batch_prepare_steps(self, job: _BatchJob, retry_failed: bool) -> Steps:
        """Price a row that needs a create. A row that already has its task is left alone."""
        row = job.row
        if row.task_id is not None:
            if not retry_failed or row.status == "succeeded":
                return {}
            if row.status != "failed":
                task = yield ("get", row.task_id, None)
                if task.get("state") not in FAILED_STATES:
                    return {}
                row.status = "failed"
            if job.redo >= BATCH_REDO_LIMIT:
                return {}
        job.quote = yield ("quote", {"model": job.model, "input_data": job.input})
        return {}

    def _batch_row_steps(self, job: _BatchJob, retry_failed: bool) -> Steps:
        """Create one row's task, unless it has one, and wait for it. Keeps ``job.row`` current."""
        row = job.row
        if job.check is not None:
            if row.task_id is not None:
                job.redo += 1  # a failed task is being redone
            uncertain = row.status == "unknown"
            earlier_cost = row.expected_cost if uncertain else None
            while True:
                row.task_id = None
                row.idempotency_key = job.key
                # An uncertain create is only safe to send again exactly as it was sent.
                row.expected_cost = earlier_cost or job.check.expected_cost
                row.worst_case_usd = _usd_text(job.worst_case_usd)
                outcome = _CreateOutcome(batch=True)
                # The server looks the key up when the request arrives, and may take long to answer.
                sent_at = self.wall_time()
                if uncertain and row.unanswered_at is None:
                    row.unanswered_at = sent_at  # unknown, but not later than this
                try:
                    created = yield (
                        "create_row",
                        {
                            "model": job.model,
                            "input_data": job.input,
                            "idempotency_key": job.key,
                            "expected_cost": row.expected_cost,
                        },
                        outcome,
                    )
                except BaseException as error:
                    if isinstance(error, SparkRayIdempotencyConflictError) and not uncertain:
                        job.found_earlier_run = True
                    if getattr(error, "outcome_unknown", False):
                        row.unanswered_at = self.wall_time()
                    elif (
                        isinstance(error, SparkRayPriceChangedError)
                        and row.unanswered_at is not None
                        and sent_at - row.unanswered_at < _UNANSWERED_SECONDS
                    ):
                        # The unanswered create of an earlier call may still be on its way.
                        advice = _attach_unsettled_price(error, job.key, batch=True)
                        _attach(error, advice, outcome_unknown=True)
                    self._batch_create_failed(row, error, uncertain)
                    if row.status != "unknown":
                        row.unanswered_at = None
                    elif uncertain:
                        row.expected_cost = earlier_cost
                    if isinstance(error, SparkRayPriceChangedError) and row.status != "unknown":
                        # The refused create may have used up its key: continue under the next one.
                        job.redo += 1
                        row.idempotency_key = job.key
                        error._recovery = (
                            "the price rose, and nothing was charged: review the new price, then "
                            "pass these rows as resume=, which creates the row's task under a new "
                            "key. Do not create it yourself"
                        )
                    raise
                row.task_id = created["taskId"]
                row.status = "accepted"
                row.unanswered_at = None
                # The first answer to a new create is never terminal, so a task that already ended
                # is from an earlier run. After a resend it may be the one this call created (a 503
                # can reject a task it stored): that one is reported, not created once more.
                ended = outcome.attempts == 1 and created.get("state") in TERMINAL_STATES
                if ended and not uncertain:
                    job.found_earlier_run = True
                if not (
                    retry_failed
                    and ended
                    and created.get("state") in FAILED_STATES
                    and job.redo < BATCH_REDO_LIMIT
                ):
                    break
                row.status = "failed"
                job.redo += 1
                uncertain, earlier_cost = False, None
        task_id = row.task_id
        assert task_id is not None
        try:
            task = yield from self._wait_steps(task_id, None, True)
        except BaseException as error:
            if isinstance(error, SparkRayTaskFailedError):
                row.status = "failed"
            _attach_accepted(error, row.idempotency_key, task_id)
            raise
        row.status = "succeeded"
        return task

    @staticmethod
    def _batch_create_failed(row: BatchRow, error: BaseException, uncertain: bool) -> None:
        """Record what a failed create means for the row."""
        if getattr(error, "task_id", None):
            row.task_id = error.task_id  # type: ignore[attr-defined]
            row.status = "accepted"
        elif isinstance(error, SparkRayIdempotencyConflictError):
            # The key covers this row's content, so only the price can differ: a task exists.
            row.status = "unknown"
            row.expected_cost = None
            error._recovery = (
                "An earlier run of this batch already created a task for this row at another "
                "price. Do not change batch_id: pass resume= with the rows of that run. Without "
                "them, find the task with list_tasks, set task_id on this row and status to "
                "'accepted', also if it failed, and pass resume= with these rows. "
                "retry_failed=True then creates a failed one again"
            )
            _attach(error, error._recovery, outcome_unknown=True)
        elif getattr(error, "outcome_unknown", False) or (
            # Refused before the earlier create was looked up. The input and the price are checked
            # after it, so the server's 400 or a changed price proves that it left no task (the
            # price only when the earlier create can no longer be on its way). So does its 413,
            # because the earlier create sent the same body.
            uncertain
            and not (getattr(error, "status", None) in (400, 413) and _refused_by_server(error))
            and not isinstance(error, SparkRayPriceChangedError)
        ):
            row.status = "unknown"
        else:
            row.status = "not_created"


# ── Local batches ─────────────────────────────────────────────────────────

BATCH_ROW_STATUSES = frozenset({"not_created", "unknown", "accepted", "succeeded", "failed"})
_BATCH_KEY = re.compile(r"(batch-[0-9a-f]{64}-\d+)(?:-r([1-9]\d{0,5}))?")


@dataclass
class BatchRow:
    """What became of one row of ``run_batch``.

    ``status`` is ``not_created`` (this call created no task for the row), ``unknown`` (a task may
    exist: the create had no clear answer, or an earlier run of the batch came to light),
    ``accepted`` (the task exists and had not finished when it was last read), ``succeeded`` or
    ``failed`` (the task ended ``failed``, ``expired`` or ``canceled``).

    ``not_created`` covers this call and the rows given as ``resume``. A row refused before the
    server looked up its key (401, 402, 403, 429), or never sent, can still have a task from an
    earlier run whose rows were not passed.

    ``idempotency_key`` is the key of the row's create. After a price change it is the new key that
    ``resume`` will use. A row whose create got no answer before the price change is ``unknown`` and
    keeps its key: ``resume`` sends it again as it was, and a row with no task moves on to a new key
    when at least a minute has passed since ``unanswered_at`` (Unix time).

    Pass the rows of the most recent error back as ``run_batch(..., resume=error.rows)``.
    ``to_dict`` gives a JSON-safe form that ``resume`` accepts as well, to continue in another
    process.
    """

    index: int
    status: str
    idempotency_key: str
    row_hash: str
    task_id: str | None = None
    expected_cost: str | None = None
    worst_case_usd: str | None = None
    error: BaseException | None = None
    unanswered_at: float | None = None

    def to_dict(self) -> dict[str, Any]:
        data = {
            "index": self.index,
            "status": self.status,
            "idempotency_key": self.idempotency_key,
            "row_hash": self.row_hash,
            "task_id": self.task_id,
            "expected_cost": self.expected_cost,
            "worst_case_usd": self.worst_case_usd,
            "unanswered_at": self.unanswered_at,
            "error": None,
        }
        if self.error is not None:
            data["error"] = {"type": type(self.error).__name__, "message": str(self.error)}
        return data


@dataclass
class _BatchJob:
    """One row while the batch runs."""

    row: BatchRow
    model: str
    input: dict[str, Any]
    base_key: str
    redo: int = 0
    quote: dict[str, Any] | None = None
    check: QuoteCheck | None = None
    result: dict[str, Any] | None = None
    # A create found a task that the caller's rows did not mention.
    found_earlier_run: bool = False

    @property
    def key(self) -> str:
        return f"{self.base_key}-r{self.redo}" if self.redo else self.base_key

    @property
    def worst_case_usd(self) -> Decimal:
        """The most this row can cost: its known task, or the create it still needs."""
        known = None
        if self.check is None or self.row.status == "unknown":
            known = parse_usd(self.row.worst_case_usd)
        quoted = self.check.worst_case_usd if self.check is not None else None
        return max(known or Decimal(0), quoted or Decimal(0))


def _batch_rows(
    rows: Sequence[Mapping[str, Any]], concurrency: int, batch_id: str,
) -> list[dict[str, Any]]:
    if type(concurrency) is not int or not 1 <= concurrency <= 64:
        raise ValueError("concurrency must be between 1 and 64")
    if not rows:
        raise ValueError("provide at least one row")
    # Freeze caller-owned inputs before quoting. Duplicate rows still need distinct keys.
    snapshot: list[dict[str, Any]] = json.loads(json.dumps(list(rows), allow_nan=False))
    digest = hashlib.sha256(
        json.dumps(
            [batch_id, snapshot], sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        ).encode()
    ).hexdigest()
    for index, row in enumerate(snapshot):
        if not isinstance(row, dict) or not isinstance(row.get("input", {}), dict):
            raise ValueError("each row needs a model and an input object")
        row["model"] = _require_identifier(row.get("model", ""), "model")
        row["input"] = row.get("input", {})
        row["key"] = f"batch-{digest}-{index}"
    return snapshot


def _batch_jobs(
    snapshot: list[dict[str, Any]], resume: Iterable[BatchRow | Mapping[str, Any]] | None,
    batch_id: str,
) -> list[_BatchJob]:
    jobs = []
    for index, row in enumerate(snapshot):
        content = json.dumps(
            [row["model"], row["input"]], sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        )
        entry = BatchRow(
            index, "not_created", row["key"], hashlib.sha256(content.encode()).hexdigest()
        )
        jobs.append(_BatchJob(entry, row["model"], row["input"], row["key"]))
    kept: set[int] = set()
    bases: set[str] = set()
    for earlier in _batch_earlier_rows(resume, len(jobs)):
        match = _BATCH_KEY.fullmatch(earlier.idempotency_key)
        assert match is not None
        bases.add(match[1])
        job = jobs[earlier.index]
        if job.row.row_hash != earlier.row_hash:
            if earlier.status in ("not_created", "failed"):
                continue  # a corrected row is a new request
            what = f"task {earlier.task_id}" if earlier.task_id else "a create with no clear answer"
            raise ValueError(
                f"row {earlier.index} already has {what} from the earlier run, but its content "
                "is different now; nothing was created. Put the original row back in its place. To "
                "pay for the changed one as well, add it at the end as a new row"
            )
        job.row, job.base_key, job.redo = earlier, match[1], int(match[2] or 0)
        kept.add(earlier.index)
    if bases:
        _batch_content_keys(jobs, kept, bases, batch_id)
    return jobs


def _batch_content_keys(
    jobs: list[_BatchJob], kept: set[int], bases: set[str], batch_id: str
) -> None:
    """Key the corrected and added rows of a continued batch by their own content.

    The usual key covers the whole manifest, so correcting a second row would change the key of the
    first one again, and rows from before that first correction would pay for it twice.
    """
    manifests = {base.rpartition("-")[0] for base in bases}
    taken = {jobs[index].base_key for index in kept}
    repeats: dict[str, int] = {}
    for index, job in enumerate(jobs):
        nth = repeats.get(job.row.row_hash, 0)
        repeats[job.row.row_hash] = nth + 1
        if index in kept or job.base_key.rpartition("-")[0] in manifests:
            continue  # a row left out of an unchanged manifest keeps the key it had
        digest = hashlib.sha256(json.dumps([batch_id, job.row.row_hash]).encode()).hexdigest()
        while (key := f"batch-{digest}-{nth}") in taken:
            nth += 1
        taken.add(key)
        job.base_key = job.row.idempotency_key = key


def _batch_earlier_rows(
    resume: Iterable[BatchRow | Mapping[str, Any]] | None, count: int
) -> list[BatchRow]:
    """All ``resume`` entries, which must cover the first rows of this batch without a gap. A row
    that was filtered out would look like a new one and be paid for again."""
    earlier = [_batch_earlier_row(item) for item in resume or ()]
    given: set[int] = set()
    for row in earlier:
        if row.index in given:
            problem = f"row {row.index} is listed twice"
            break
        given.add(row.index)
    else:
        missing = next((index for index in range(len(given)) if index not in given), None)
        if missing is not None:
            problem = f"row {missing} is missing"
        elif len(given) > count:
            problem = f"it has {len(given)} rows, but this batch has {count}"
        else:
            return earlier
    raise ValueError(
        f"resume does not fit this batch: {problem}. Nothing was sent. Pass all the rows of the "
        "most recent run_batch error, unfiltered, and keep every row of that run in its place"
    )


def _batch_earlier_row(item: object) -> BatchRow:
    """One ``resume`` entry as a fresh BatchRow. Anything incomplete is refused: guessing here
    could pay for a row twice."""
    data = item.to_dict() if isinstance(item, BatchRow) else item
    if not isinstance(data, Mapping):
        raise ValueError("resume takes the rows of an earlier run_batch error")
    row = BatchRow(**{
        name: data.get(name)
        for name in ("index", "status", "idempotency_key", "row_hash", "task_id",
                     "expected_cost", "worst_case_usd", "unanswered_at")
    })  # type: ignore[arg-type]
    needs_task = row.status in ("accepted", "succeeded", "failed")
    if (
        type(row.index) is not int
        or row.index < 0
        or not isinstance(row.status, str)
        or row.status not in BATCH_ROW_STATUSES
        or not isinstance(row.row_hash, str)
        or not isinstance(row.idempotency_key, str)
        or not _BATCH_KEY.fullmatch(row.idempotency_key)
        or (needs_task and not (isinstance(row.task_id, str) and row.task_id.strip()))
        or (not needs_task and row.task_id is not None)
        or (row.status != "not_created" and parse_usd(row.worst_case_usd) is None)
        or (row.expected_cost is not None and parse_usd(row.expected_cost) is None)
        or (row.unanswered_at is not None and type(row.unanswered_at) not in (int, float))
    ):
        raise ValueError(
            f"resume entry {data.get('index')!r} is incomplete; pass error.rows, or its to_dict() "
            "form, unchanged"
        )
    return row


def _batch_guard(jobs: list[_BatchJob], ceiling: Decimal) -> None:
    """Bound the whole batch, tasks of an earlier run included, before anything is created."""
    pending = [job for job in jobs if job.quote is not None]
    if not pending:
        return  # only reading results that are already paid for
    for job in pending:
        quote = job.quote
        assert quote is not None
        if quote.get("currency", "USD") != "USD":
            raise SparkRayQuoteUnusableError("expected USD quotes")
        if quote.get("maxAmountUsd") not in (None, ""):
            check_quote({"amountUsd": quote["maxAmountUsd"]})
        job.check = check_quote(quote)
    total = sum((job.worst_case_usd for job in jobs), Decimal(0))
    check_quote({"amountUsd": str(total)}, ceiling)


def _stops_batch(job: _BatchJob, error: BaseException) -> bool:
    """Whether to stop creating rows: yes, unless the error is about this row's own content."""
    if isinstance(error, SparkRayTaskFailedError):
        return False
    return not (
        job.row.task_id is None
        and isinstance(error, SparkRayApiError)
        and error.status in _ROW_REFUSED_HTTP
    )


def _refused_by_server(error: BaseException | None) -> bool:
    """Whether the server itself refused this create. Any other answer with the same status may be
    a proxy's own, which says nothing about the key: the server never saw the request."""
    return isinstance(error, SparkRayApiError) and (
        (error.status, error.type, error.code) in _CREATE_REFUSALS
    )


def _has_no_task(error: BaseException | None) -> bool:
    """Whether a refused create proves that its key has no task: the server looks the key up
    before it checks the request, the price and the number of active tasks."""
    return isinstance(error, SparkRayConcurrencyLimitError) or _refused_by_server(error)


def _attach_batch(error: BaseException, jobs: list[_BatchJob]) -> None:
    if any(job.found_earlier_run for job in jobs):
        # That run may have created tasks for the rows this call did not get to as well.
        for job in jobs:
            if job.row.status == "not_created" and not _has_no_task(job.row.error):
                job.row.worst_case_usd = _usd_text(job.worst_case_usd)
                job.row.expected_cost = None
                job.row.status = "unknown"
    rows = [replace(job.row) for job in jobs]
    counts = ", ".join(
        f"{sum(row.status == status for row in rows)} {label}"
        for status, label in (
            ("succeeded", "succeeded"), ("failed", "failed"), ("accepted", "still running"),
            ("unknown", "uncertain"), ("not_created", "not created"),
        )
        if any(row.status == status for row in rows)
    )
    _attach(error, results=[job.result for job in jobs], rows=rows)
    error.add_note(
        f"run_batch: {counts}. Finished results are in error.results. Call run_batch again with "
        "resume=error.rows to continue without paying again for rows that have a task"
    )


def _download_file(
    ticket: Mapping[str, Any], task_id: str, directory: Path, index: int, timeout: float,
    transport: Transport, pool: _ConnectionPool | None = None,
) -> Path:
    url = str(ticket.get("url", ""))
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("expected an HTTPS download URL")
    name = str(ticket.get("key") or parsed.path).split("/")[-1] or "output"
    filename = re.sub(r"[^a-zA-Z0-9_.-]", "_", f"{task_id}-{index}-{name}")
    path = directory / filename
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as output:
            if pool is not None and transport == pool.request:
                # Stream media separately from the capped JSON transport. No API headers.
                pool.download_to(url, output, timeout)
            elif transport is _urllib_transport:
                with urllib.request.urlopen(url, timeout=timeout) as response:
                    shutil.copyfileobj(response, output)
            else:
                status, _, data = transport("GET", url, {}, None, timeout)
                if not 200 <= status < 300:
                    raise OSError(f"download failed (HTTP {status})")
                output.write(data)
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    return path


# ── Asset library ─────────────────────────────────────────────────────────


def _asset_create_body(
    *, source: str, task_id: str | None, key: str | None, file_id: str | None, name: str | None
) -> dict[str, Any]:
    if source not in ASSET_SOURCES:
        raise ValueError(f"source must be one of {sorted(ASSET_SOURCES)}, got {source!r}")
    given = {"task_id": task_id, "key": key, "file_id": file_id}
    allowed = {"task_output": {"task_id", "key"}, "upload": {"file_id"}}[source]
    foreign = sorted(
        field for field, value in given.items() if value is not None and field not in allowed
    )
    if foreign:
        raise ValueError(
            f"{', '.join(foreign)} does not apply to source={source!r}; "
            "send exactly one source per save"
        )
    body: dict[str, Any] = {"source": source}
    if source == "task_output":
        body["taskId"] = _require_identifier(task_id, "task_id")
        if key is not None:
            body["key"] = _require_text(key, "key")
    else:
        body["fileId"] = _require_identifier(file_id, "file_id")
    if name is not None:
        if not isinstance(name, str):
            raise ValueError("name must be a string")
        body["name"] = name
    return body


def _asset_list_query(
    *,
    kind: str | None,
    source: str | None,
    q: str | None,
    favorite: bool | None,
    model: str | Sequence[str] | None,
    tag: str | Sequence[str] | None,
    sort: str | None,
) -> dict[str, str | list[str] | None]:
    if favorite is not None and not isinstance(favorite, bool):
        raise ValueError("favorite must be True, False or None")
    if sort is not None and sort not in ASSET_SORTS:
        raise ValueError(f"sort must be one of {sorted(ASSET_SORTS)}, got {sort!r}")
    if source is not None and source not in ASSET_SOURCES:
        raise ValueError(f"source must be one of {sorted(ASSET_SOURCES)}, got {source!r}")
    return {
        "kind": _optional_text(kind, "kind"),
        "source": source,
        "q": _optional_text(q, "q"),
        # False is a filter of its own ("not favorites"), so it is sent rather than dropped.
        "favorite": None if favorite is None else ("true" if favorite else "false"),
        "model": _optional_repeated(model, "model"),
        "tag": _optional_repeated(tag, "tag"),
        "sort": sort,
    }


def _asset_update_body(
    name: str | None, favorite: bool | None, tags: Sequence[str] | None
) -> dict[str, Any]:
    body: dict[str, Any] = {}
    if name is not None:
        if not isinstance(name, str):
            raise ValueError("name must be a string")
        body["name"] = name
    if favorite is not None:
        if not isinstance(favorite, bool):
            raise ValueError("favorite must be True or False")
        body["favorite"] = favorite
    if tags is not None:
        # An empty list is a real value: it clears every tag.
        if isinstance(tags, str) or not all(isinstance(tag, str) for tag in tags):
            raise ValueError("tags must be a list of strings")
        body["tags"] = list(tags)
    if not body:
        raise ValueError("update needs a name, a favorite flag, tags, or a combination")
    return body


def _default_asset_name(path: str) -> str | None:
    base = os.path.basename(os.fspath(path)).strip()
    return base[:ASSET_NAME_MAX_CHARS] or None


class SparkRayAssets:
    """The long-lived asset library of the key's workspace.

    Saved files keep a stable ``sparkray://a/<id>`` reference (``uri``) that works in model inputs
    until the asset is deleted. Reading needs the ``read_assets`` permission, changing it
    ``manage_assets``. ``url`` is a short-lived signed link: show it, store ``uri``.

    Reach it as ``client.assets``. Asset ids are accepted as ``ast_...`` or as the
    ``sparkray://a/ast_...`` reference. Invalid arguments raise ValueError before any request.
    """

    def __init__(self, client: SparkRayClient) -> None:
        self._client = client

    def create(
        self,
        *,
        source: str,
        task_id: str | None = None,
        key: str | None = None,
        file_id: str | None = None,
        name: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Save a file to the library and return the saved asset.

        - ``source="task_output"`` with ``task_id`` and, when the task produced more than one
          output, the output ``key``.
        - ``source="upload"`` with ``file_id``, a committed upload.

        Saving the same source again returns the asset you already have. An Idempotency-Key is
        sent (generated when omitted) so the client's own retries of this call are safe.
        """
        body = _asset_create_body(
            source=source, task_id=task_id, key=key, file_id=file_id, name=name
        )
        return self._client._request(  # type: ignore[no-any-return]
            "POST",
            f"{JOBS_PREFIX}/assets",
            body=body,
            headers={"Idempotency-Key": _idempotency_key(idempotency_key)},
            capability="manage_assets",
        )

    def list(
        self,
        *,
        kind: str | None = None,
        source: str | None = None,
        q: str | None = None,
        favorite: bool | None = None,
        model: str | Sequence[str] | None = None,
        tag: str | Sequence[str] | None = None,
        sort: str | None = None,
    ) -> dict[str, Any]:
        """Every matching asset in one response: ``items``, ``usage`` and ``limits``.

        - ``kind``: ``image``, ``video`` or ``audio``.
        - ``source``: ``task_output`` or ``upload``.
        - ``q``: a case-insensitive substring of the name, model or tags.
        - ``favorite``: True lists only favorites, False only the rest; None leaves it off.
        - ``model``: one model ID or several.
        - ``tag``: one tag or several; an asset must carry all of them.
        - ``sort``: ``recent`` (the default), ``oldest``, ``name`` or ``size``.

        The library is not paginated.
        """
        query = _asset_list_query(
            kind=kind, source=source, q=q, favorite=favorite, model=model, tag=tag, sort=sort
        )
        return self._client._request(  # type: ignore[no-any-return]
            "GET", _with_query(f"{JOBS_PREFIX}/assets", query), capability="read_assets"
        )

    def iter_all(
        self,
        *,
        kind: str | None = None,
        source: str | None = None,
        q: str | None = None,
        favorite: bool | None = None,
        model: str | Sequence[str] | None = None,
        tag: str | Sequence[str] | None = None,
        sort: str | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Every matching asset, one at a time. The arguments are checked when this is called;
        the request is sent when iteration starts."""
        query = _asset_list_query(
            kind=kind, source=source, q=q, favorite=favorite, model=model, tag=tag, sort=sort
        )

        def items() -> Iterator[dict[str, Any]]:
            listing = self._client._request(
                "GET", _with_query(f"{JOBS_PREFIX}/assets", query), capability="read_assets"
            )
            yield from _page_items(listing, "items")

        return items()

    def get(self, asset_id: str) -> dict[str, Any]:
        """One asset with a fresh short-lived ``url``. 410 when its file is gone."""
        return self._client._request(  # type: ignore[no-any-return]
            "GET", _asset_path(asset_id), capability="read_assets"
        )

    def update(
        self,
        asset_id: str,
        *,
        name: str | None = None,
        favorite: bool | None = None,
        tags: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Rename an asset, mark or unmark it as a favorite, replace its tags, or any combination.

        Only the fields given change; ``tags=[]`` clears every tag. Returns the updated asset.
        """
        body = _asset_update_body(name, favorite, tags)
        return self._client._request(  # type: ignore[no-any-return]
            "PATCH", _asset_path(asset_id), body=body, capability="manage_assets"
        )

    def delete(self, asset_id: str) -> dict[str, Any]:
        """Delete an asset; its ``uri`` stops working in new requests."""
        return self._client._request(  # type: ignore[no-any-return]
            "DELETE", _asset_path(asset_id), capability="manage_assets"
        )

    def upload_file(
        self,
        path: str,
        *,
        name: str | None = None,
        content_type: str | None = None,
    ) -> dict[str, Any]:
        """Upload a local file and save it to the library; returns the saved asset.

        ``name`` defaults to the file's base name, cut to 80 characters. Nothing is saved when the
        upload fails.
        """
        uploaded = self._client.upload_file(path, content_type=content_type)
        if name is None:
            name = _default_asset_name(path)
        return self.create(source="upload", file_id=str(uploaded["fileId"]), name=name)


class AsyncSparkRayAssets:
    """The async counterpart of SparkRayAssets (``async_client.assets``)."""

    def __init__(
        self,
        assets: SparkRayAssets,
        *,
        _run: Callable[..., Any] | None = None,
    ) -> None:
        self._assets = assets
        self._run = _run or asyncio.to_thread

    async def create(
        self,
        *,
        source: str,
        task_id: str | None = None,
        key: str | None = None,
        file_id: str | None = None,
        name: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        return await self._run(
            self._assets.create,
            source=source, task_id=task_id, key=key, file_id=file_id, name=name,
            idempotency_key=idempotency_key,
        )

    async def list(
        self,
        *,
        kind: str | None = None,
        source: str | None = None,
        q: str | None = None,
        favorite: bool | None = None,
        model: str | Sequence[str] | None = None,
        tag: str | Sequence[str] | None = None,
        sort: str | None = None,
    ) -> dict[str, Any]:
        return await self._run(
            self._assets.list,
            kind=kind, source=source, q=q, favorite=favorite, model=model, tag=tag, sort=sort,
        )

    def iter_all(
        self,
        *,
        kind: str | None = None,
        source: str | None = None,
        q: str | None = None,
        favorite: bool | None = None,
        model: str | Sequence[str] | None = None,
        tag: str | Sequence[str] | None = None,
        sort: str | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Every matching asset (``async for``). The arguments are checked when this is called."""
        iterator = self._assets.iter_all(
            kind=kind, source=source, q=q, favorite=favorite, model=model, tag=tag, sort=sort,
        )
        return _async_iter(iterator, run=self._run)

    async def get(self, asset_id: str) -> dict[str, Any]:
        return await self._run(self._assets.get, asset_id)

    async def update(
        self,
        asset_id: str,
        *,
        name: str | None = None,
        favorite: bool | None = None,
        tags: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        return await self._run(
            self._assets.update, asset_id, name=name, favorite=favorite, tags=tags
        )

    async def delete(self, asset_id: str) -> dict[str, Any]:
        return await self._run(self._assets.delete, asset_id)

    async def upload_file(
        self, path: str, *, name: str | None = None, content_type: str | None = None
    ) -> dict[str, Any]:
        return await self._run(
            self._assets.upload_file, path, name=name, content_type=content_type
        )


_EXHAUSTED = object()


async def _async_iter(
    iterator: Iterator[dict[str, Any]],
    *,
    run: Callable[..., Any] | None = None,
) -> AsyncIterator[dict[str, Any]]:
    """Drive a blocking iterator from a worker thread, one item at a time."""
    runner = run or asyncio.to_thread
    while True:
        item = await runner(next, iterator, _EXHAUSTED)
        if item is _EXHAUSTED:
            return
        yield item  # type: ignore[misc]


# ── The client ────────────────────────────────────────────────────────────


class SparkRayClient(_Core):
    """Synchronous SparkRay client.

    The key comes from ``api_key`` or the ``SPARKRAY_API_KEY`` environment variable. Every
    request is bounded by ``request_timeout_seconds`` including its retries (default 30 s, 40 s for
    creating a task and 50 s for ``enhance_prompt``); reads, quotes, purges and keyed creates are
    retried up to ``max_retries`` times on network errors, 429 and 5xx (never streams, never other
    4xx).
    """

    assets: SparkRayAssets

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str = API_BASE_URL,
        transport: Transport | None = None,
        stream_transport: StreamTransport | None = None,
        ssl_context: ssl.SSLContext | None = None,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        wall_time: Callable[[], float] = time.time,
        random_value: Callable[[], float] = random.random,
        request_timeout_seconds: float | None = None,
        upload_timeout_seconds: float = UPLOAD_TIMEOUT_SECONDS,
        stream_timeout_seconds: float = STREAM_IDLE_TIMEOUT_SECONDS,
        wait_timeout_seconds: float | None = None,
        max_retries: int = DEFAULT_MAX_RETRIES,
    ) -> None:
        self.api_key = api_key or os.environ.get("SPARKRAY_API_KEY", "")
        if not self.api_key:
            raise ValueError("SPARKRAY_API_KEY is required")
        if "\r" in self.api_key or "\n" in self.api_key:
            raise ValueError("the API key must not contain line breaks")
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer")
        self.base_url = _normalise_base_url(base_url)
        # Looked up at call time rather than bound as a default, so the module-level transports
        # can be replaced in tests (e.g. mock.patch.object(_client, "_urllib_transport", ...)).
        use_pool = transport is None and _urllib_transport is _DEFAULT_URLLIB_TRANSPORT
        if use_pool:
            self._pool: _ConnectionPool | None = _ConnectionPool(
                ssl_context=ssl_context, monotonic=monotonic
            )
            self.transport: Transport = self._pool.request
            self._pool_finalizer: weakref.finalize[Any, Any] | None = weakref.finalize(
                self, self._pool.close
            )
        else:
            self._pool = None
            self.transport = transport or _urllib_transport
            self._pool_finalizer = None

        if (
            stream_transport is None
            and _urllib_stream_transport is _DEFAULT_URLLIB_STREAM_TRANSPORT
            and self._pool is not None
        ):
            self.stream_transport: StreamTransport = self._pool.open_stream
        else:
            self.stream_transport = stream_transport or _urllib_stream_transport
        self.sleep = sleep
        self.monotonic = monotonic
        self.wall_time = wall_time
        self.random_value = random_value
        #: None selects the defaults: 30 s, and 40 s for creating a task. A value applies to both.
        self._default_timeouts = request_timeout_seconds is None
        self.request_timeout_seconds: float = (
            REQUEST_TIMEOUT_SECONDS if request_timeout_seconds is None else request_timeout_seconds
        )
        self.upload_timeout_seconds = upload_timeout_seconds
        self.stream_timeout_seconds = stream_timeout_seconds
        #: None waits until the task's deadlineAt plus a 60 s grace period.
        self.wait_timeout_seconds = wait_timeout_seconds
        self.max_retries = max_retries
        self.assets = SparkRayAssets(self)

    def close(self) -> None:
        """Close any idle sockets held by this client's connection pool."""
        if self._pool is not None:
            self._pool.close()

    def __enter__(self) -> SparkRayClient:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    # ── Models ────────────────────────────────────────────────────────────

    def list_model_ids(self) -> dict[str, Any]:
        """``{"object": "list", "data": [{"id", "object", "created", "owned_by", ...}]}``.

        Free and read-only, and it needs no key permission: the connectivity check.
        """
        return self._request("GET", "/v1/models")  # type: ignore[no-any-return]

    def list_models(
        self,
        *,
        modality: str | None = None,
        provider: str | None = None,
        task: str | None = None,
        search: str | None = None,
        include_schema: bool | None = None,
        include_examples: bool | None = None,
    ) -> dict[str, Any]:
        """The model catalogue with prices. Free and read-only."""
        query = {
            "modality": modality,
            "provider": provider,
            "task": task,
            "search": search,
            "includeSchema": None if include_schema is None else str(int(include_schema)),
            "includeExamples": None if include_examples is None else str(int(include_examples)),
        }
        return self._request(  # type: ignore[no-any-return]
            "GET", _with_query(f"{JOBS_PREFIX}/models", query)
        )

    def get_model(self, model: str) -> dict[str, Any]:
        """One model with its input schema and pricing detail. Free and read-only.

        Model IDs contain ``/`` and travel as path segments.
        """
        model_id = _require_identifier(model, "model")
        encoded = urllib.parse.quote(model_id.strip("/"), safe="/")
        return self._request(  # type: ignore[no-any-return]
            "GET", f"{JOBS_PREFIX}/models/{encoded}"
        )

    # ── Tasks ─────────────────────────────────────────────────────────────

    def quote_task(
        self, *, model: str, input_data: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        """Price a task without creating it. Free, read-only, reserves nothing.

        The quote is an estimate, not a locked price. ``amountUsd`` is the amount that would be
        reserved for this exact input; some models add ``maxAmountUsd`` (the worst case). Check it
        with ``check_quote`` before creating, or let ``run`` do both. A 503 raises
        SparkRayPricingUnavailableError.
        """
        body = {"model": _require_identifier(model, "model"), "input": dict(input_data or {})}
        return self._request(  # type: ignore[no-any-return]
            "POST", f"{JOBS_PREFIX}/jobs/quote", body=body, capability="run_models", pricing=True
        )

    def create_task(
        self,
        *,
        model: str,
        input_data: Mapping[str, Any] | None = None,
        idempotency_key: str | None = None,
        expected_cost: str | Decimal | None = None,
        webhook_url: str | None = None,
        callback_url: str | None = None,
    ) -> dict[str, Any]:
        """Create one asynchronous task (paid). Returns ``taskId``, ``state``, ``estimatedCost``.

        Accepted is not finished: wait with ``wait_for_terminal``. ``estimatedCost`` is the amount
        reserved, not the final charge.

        ``idempotency_key`` identifies this logical create; one is generated when omitted, and the
        client's own retries reuse it. Keep it when you resend after an uncertain outcome: the
        same key and request return the original task instead of a second paid one, while the
        same key with a different request answers 409. Every error raised here carries the key that
        was used as ``idempotency_key``; ``outcome_unknown`` says the task may exist.

        ``expected_cost`` (a decimal string, normally a quote's ``amountUsd``) makes the server
        refuse with SparkRayPriceChangedError when it would reserve more.
        ``webhook_url`` (public HTTPS) receives ``task.succeeded`` / ``task.failed``;
        ``callback_url`` is an older name for it.
        """
        return self._create_task(
            _CreateOutcome(), model=model, input_data=input_data, idempotency_key=idempotency_key,
            expected_cost=expected_cost, webhook_url=webhook_url, callback_url=callback_url,
        )

    def _create_task(
        self,
        outcome: _CreateOutcome,
        *,
        model: str,
        input_data: Mapping[str, Any] | None = None,
        idempotency_key: str | None = None,
        expected_cost: str | Decimal | None = None,
        webhook_url: str | None = None,
        callback_url: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "model": _require_identifier(model, "model"),
            "input": dict(input_data or {}),
        }
        if expected_cost is not None:
            amount = parse_usd(expected_cost)
            if amount is None or amount <= 0:
                raise ValueError("expected_cost must be a positive decimal USD string")
            body["expectedCost"] = (
                expected_cost if isinstance(expected_cost, str) else _usd_text(amount)
            )
        if webhook_url is not None and callback_url is not None and webhook_url != callback_url:
            raise ValueError("pass webhook_url or callback_url, not two different URLs")
        hook = webhook_url if webhook_url is not None else callback_url
        if hook is not None:
            body["webhookUrl"] = _require_text(hook, "webhook_url")
        return self._create("/v1/tasks", body, _idempotency_key(idempotency_key), outcome)

    def _default_timeout(self, seconds: float) -> float:
        """``seconds``, unless the caller chose a request timeout."""
        if self._default_timeouts and self.request_timeout_seconds == REQUEST_TIMEOUT_SECONDS:
            return seconds
        return self.request_timeout_seconds

    def _create(
        self, path: str, body: Mapping[str, Any], key: str, outcome: _CreateOutcome | None = None
    ) -> dict[str, Any]:
        """Send one paid create under ``key``; an error says what became of it."""
        timeout = self._default_timeout(CREATE_TIMEOUT_SECONDS)
        outcome = outcome or _CreateOutcome()
        try:
            created, _ = self._request_with_headers(
                "POST",
                path,
                body=body,
                headers={"Idempotency-Key": key},
                timeout_seconds=timeout,
                capability="run_models",
                outcome=outcome,
            )
            return _normalize_task(created)
        except BaseException as error:
            _attach_create(error, key, outcome)
            raise

    def get_task(self, task_id: str, *, timeout_seconds: float | None = None) -> dict[str, Any]:
        """The task record. ``cost`` is the reservation until ``settled`` is true, then the
        final charge. ``errorCode == "review_pending"`` on a non-terminal task means it is being
        verified: keep polling (see ``is_review_pending``)."""
        record = self._request(
            "GET", _task_path(task_id), timeout_seconds=timeout_seconds, capability="read_tasks"
        )
        return _normalize_task(record)

    def _poll_task(
        self, task_id: str, *, timeout_seconds: float | None = None
    ) -> tuple[dict[str, Any], float | None]:
        """Single non-retried poll used by ``wait_for_terminal``, returning ``(task, hint_s)``."""
        record, headers = self._request_with_headers(
            "GET",
            _task_path(task_id),
            timeout_seconds=timeout_seconds,
            retryable=False,
            capability="read_tasks",
        )
        return _normalize_task(record), _parse_poll_after_ms(_header(headers, POLL_HINT_HEADER))

    def list_tasks(
        self,
        *,
        from_date: str | None = None,
        to_date: str | None = None,
        state: str | Sequence[str] | None = None,
        model: str | Sequence[str] | None = None,
        task_id: str | None = None,
        q: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """One page of this key's tasks, newest first.

        Returns ``{"object": "list", "data": [...], "has_more", "next_cursor"}``. ``from_date``
        (inclusive) and ``to_date`` (exclusive) are RFC 3339 or ``YYYY-MM-DD`` UTC; ``state`` and
        ``model`` take one value or several; ``task_id`` matches one task exactly; ``q`` matches a
        task or request ID exactly. Use ``iter_tasks`` to walk every page.
        """
        query = _task_list_query(
            from_date=from_date, to_date=to_date, state=state, model=model, task_id=task_id,
            q=q, limit=limit, cursor=cursor,
        )
        page = self._request(
            "GET", _with_query("/v1/tasks", query), capability="read_tasks"
        )
        if not isinstance(page, dict):
            raise SparkRayApiError("task listing was not a JSON object", status=200)
        page["data"] = [_normalize_task(item) for item in _page_items(page, "data")]
        return page

    def iter_tasks(
        self,
        *,
        from_date: str | None = None,
        to_date: str | None = None,
        state: str | Sequence[str] | None = None,
        model: str | Sequence[str] | None = None,
        task_id: str | None = None,
        q: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Every matching task, following ``next_cursor`` page by page.

        Filters are repeated unchanged on every page. ``limit`` is the page size. The arguments
        are checked when this is called, not when iteration starts.
        """
        _task_list_query(
            from_date=from_date, to_date=to_date, state=state, model=model, task_id=task_id,
            q=q, limit=limit, cursor=cursor,
        )

        def pages() -> Iterator[dict[str, Any]]:
            seen: set[str] = set()
            page_cursor = cursor
            while True:
                page = self.list_tasks(
                    from_date=from_date, to_date=to_date, state=state, model=model,
                    task_id=task_id, q=q, limit=limit, cursor=page_cursor,
                )
                yield from page["data"]
                page_cursor = _next_task_cursor(page, seen)
                if page_cursor is None:
                    return

        return pages()

    def retry_task(
        self,
        task_id: str,
        idempotency_key: str | None = None,
        *,
        expected_cost: str | Decimal | None = None,
    ) -> dict[str, Any]:
        """Create a NEW paid task from a task's retained request.

        Returns ``taskId``, ``sourceTaskId``, ``state`` and ``estimatedCost``. The key is
        generated when omitted and reused for this call's own retries. ``expected_cost`` must be a
        positive decimal; a higher reservation is refused with SparkRayPriceChangedError.
        """
        body: dict[str, Any] = {"taskId": _require_identifier(task_id, "task_id")}
        if expected_cost is not None:
            amount = parse_usd(expected_cost)
            if amount is None or amount <= 0:
                raise ValueError("expected_cost must be a positive decimal USD string")
            body["expectedCost"] = (
                expected_cost if isinstance(expected_cost, str) else _usd_text(amount)
            )
        return self._create(
            f"{JOBS_PREFIX}/jobs/retry", body, _idempotency_key(idempotency_key, 200)
        )

    def purge_task(self, task_id: str) -> dict[str, Any]:
        """Permanently remove a settled task's inputs and outputs. Billing records stay.

        Idempotent, so it is retried like a read. Not a cancel: there is no cancel endpoint.
        Answers 409 while the task is queued, running, being verified or not yet settled.
        """
        return self._request(  # type: ignore[no-any-return]
            "DELETE", f"{_task_path(task_id)}/content", capability="purge_tasks"
        )

    def wait_for_terminal(
        self,
        task_id: str,
        *,
        timeout_seconds: float | None = None,
        raise_on_failure: bool = False,
        interval: float | None = None,
        max_interval: float | None = None,
    ) -> dict[str, Any]:
        """Poll until the task is terminal and return the record.

        Polls starting at 2 s (2 s -> 3 s -> 4.5 s in the first 15 s), progressively backing off
        to 20 s with jitter, and honours ``Retry-After`` and ``X-SparkRay-Poll-After-Ms`` headers.
        Pass ``interval`` / ``max_interval`` to override the default polling cadence. Transient
        poll errors are retried within the same deadline without nested inner retries. The default
        deadline is the task's ``deadlineAt`` plus 60 s (or the client's ``wait_timeout_seconds``);
        on timeout SparkRayWaitTimeoutError carries ``task_id`` and the task keeps running.
        ``raise_on_failure`` raises SparkRayTaskFailedError for ``failed``, ``expired`` and
        ``canceled`` instead of returning them.
        """
        task_id = _require_identifier(task_id, "task_id")
        return _drive(
            self._wait_steps(
                task_id,
                timeout_seconds,
                raise_on_failure,
                interval=interval,
                max_interval=max_interval,
            ),
            self._perform,
        )

    def run(
        self,
        *,
        model: str,
        input_data: Mapping[str, Any] | None = None,
        max_cost_usd: UsdAmount,
        idempotency_key: str | None = None,
        webhook_url: str | None = None,
        wait: bool = True,
        timeout_seconds: float | None = None,
    ) -> dict[str, Any]:
        """Quote, check, create and (by default) wait: the guarded paid run.

        1. Quotes the exact request (free). No usable price raises SparkRayQuoteUnusableError and
           a failed quote raises its own error: either way nothing is created.
        2. A worst case above ``max_cost_usd`` raises SparkRayBudgetExceededError.
        3. Creates the task with ``expectedCost`` = the quoted ``amountUsd``. If the price rose in
           between, SparkRayPriceChangedError is raised and nothing is resubmitted.
        4. With ``wait`` (the default) returns the terminal record, raising SparkRayTaskFailedError
           for a failed task and SparkRayWaitTimeoutError (with ``task_id``) on timeout.

        Once the task exists, every error raised here (a cancellation and KeyboardInterrupt
        included) carries ``task_id`` and ``idempotency_key``. An error of the create itself
        carries the key, and ``outcome_unknown`` when the task may exist.
        """
        steps = self._run_steps(
            model=model, input_data=input_data, max_cost_usd=max_cost_usd,
            idempotency_key=idempotency_key, webhook_url=webhook_url, wait=wait,
            timeout_seconds=timeout_seconds,
        )
        return _drive(steps, self._perform)

    def run_batch(
        self, rows: Sequence[Mapping[str, Any]], *, max_total_cost_usd: UsdAmount,
        concurrency: int = 4, batch_id: str = "", retry_failed: bool = False,
        resume: Iterable[BatchRow | Mapping[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        """Quote all rows, bound combined exposure, then create and wait in manifest order.

        A row whose task fails, or whose own request is refused, does not stop the others. An
        error that would hit every row (401, 402, 403, rate limit, network, 5xx) stops new
        creates; rows that already have a task are still waited for. Either way the error of the
        first such row is raised at the end, with ``results`` (one entry per row, None where there
        is no result) and ``rows`` (one BatchRow per row).

        ``resume`` takes the ``rows`` of the most recent such error, all of them: a gap raises
        ValueError before anything is sent. Rows that have a task keep it and are only read, also
        when other rows were corrected or appended; a row with no clear answer is sent again
        exactly as before. A changed row that already has a task raises ValueError.

        ``retry_failed`` creates a new paid task for rows whose earlier task failed. Without it
        they report the same failure again. Each row creates at most one new task per call.

        ``max_total_cost_usd`` bounds the whole batch, including tasks kept from ``resume``.
        """
        ceiling = _positive_usd(max_total_cost_usd, "max_total_cost_usd")
        jobs = _batch_jobs(_batch_rows(rows, concurrency, batch_id), resume, batch_id)

        def drive(job: _BatchJob, steps: Steps) -> dict[str, Any]:
            try:
                return _drive(steps, self._perform)
            except BaseException as error:
                job.row.error = error
                raise

        def prepare(job: _BatchJob) -> None:
            drive(job, self._batch_prepare_steps(job, retry_failed))

        def run_row(job: _BatchJob) -> None:
            job.result = drive(job, self._batch_row_steps(job, retry_failed))

        try:
            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                list(pool.map(prepare, jobs))
                _batch_guard(jobs, ceiling)
                pending: dict[Future[None], int] = {}
                next_index = 0
                first_error: tuple[int, BaseException] | None = None
                stopped = False
                while next_index < len(jobs) and len(pending) < concurrency:
                    pending[pool.submit(run_row, jobs[next_index])] = next_index
                    next_index += 1
                while pending:
                    done, _ = wait_futures(pending.keys(), return_when=FIRST_COMPLETED)
                    # Inspect every completed future in this batch before submitting any new paid
                    # row.
                    for future in done:
                        idx = pending.pop(future)
                        error = future.exception()
                        if error is None:
                            continue
                        stopped = stopped or _stops_batch(jobs[idx], error)
                        if first_error is None or idx < first_error[0]:
                            first_error = (idx, error)
                    while not stopped and next_index < len(jobs) and len(pending) < concurrency:
                        pending[pool.submit(run_row, jobs[next_index])] = next_index
                        next_index += 1
                if first_error is not None:
                    raise first_error[1]
        except BaseException as error:
            _attach_batch(error, jobs)
            raise
        return [job.result for job in jobs if job.result is not None]

    def download_outputs(
        self, task: Mapping[str, Any], directory: str | os.PathLike[str],
    ) -> list[Path]:
        """Download available outputs with fresh links, refusing to overwrite existing files."""
        folder = Path(directory)
        folder.mkdir(parents=True, exist_ok=True)
        assets = output_assets(task) or [{"url": url} for url in output_urls(task)]
        paths: list[Path] = []
        try:
            for index, asset in enumerate(assets, 1):
                if asset.get("pending") or asset.get("unavailable"):
                    continue
                ticket = (
                    self.create_download_url(task["taskId"], asset["key"])
                    if asset.get("key") else asset
                )
                paths.append(_download_file(
                    ticket, task["taskId"], folder, index,
                    self.upload_timeout_seconds, self.transport, self._pool,
                ))
        except BaseException:
            for path in paths:
                path.unlink(missing_ok=True)
            raise
        return paths

    def runBatch(
        self, rows: Sequence[Mapping[str, Any]], *, maxTotalCostUsd: UsdAmount,
        concurrency: int = 4, batchId: str = "", retryFailed: bool = False,
        resume: Iterable[BatchRow | Mapping[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        """Equivalent to run_batch with the TypeScript option names."""
        return self.run_batch(
            rows, max_total_cost_usd=maxTotalCostUsd, concurrency=concurrency, batch_id=batchId,
            retry_failed=retryFailed, resume=resume,
        )

    downloadOutputs = download_outputs

    def _perform(self, action: Action) -> Any:
        kind = action[0]
        if kind == "poll":
            return self._poll_task(action[1], timeout_seconds=action[2])
        if kind == "get":
            return self.get_task(action[1], timeout_seconds=action[2])
        if kind == "sleep":
            self.sleep(action[1])
            return None
        if kind == "quote":
            return self.quote_task(**action[1])
        if kind == "create":
            return self.create_task(**action[1])
        if kind == "create_row":
            return self._create_task(action[2], **action[1])
        raise AssertionError(f"unknown action {kind!r}")

    # ── Streaming ─────────────────────────────────────────────────────────

    def stream(
        self, *, model: str, input_data: Mapping[str, Any] | None = None
    ) -> SparkRayStream:
        """Start a streamed text generation (paid) and return the stream to iterate.

        A failure before the stream starts raises the same typed errors as any request (402, 403,
        429, 503 ...). A stream is never retried automatically: a retry is a second paid request.
        """
        body = {"model": _require_identifier(model, "model"), "input": dict(input_data or {})}
        headers = {
            "Accept": "text/event-stream",
            "User-Agent": _user_agent(),
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        url = f"{self.base_url}{JOBS_PREFIX}/jobs/stream"
        encoded = json.dumps(body, separators=(",", ":")).encode()
        try:
            status, response_headers, lines = self.stream_transport(
                "POST", url, headers, encoded, self.stream_timeout_seconds
            )
        except TimeoutError as error:
            raise SparkRayTimeoutError(
                f"the stream did not start within {self.stream_timeout_seconds}s; it is not "
                "retried automatically"
            ) from error
        except (OSError, http.client.HTTPException) as error:
            raise SparkRayConnectionError(f"network request failed: {error}") from error
        content_type = (_header(response_headers, "Content-Type") or "").lower()
        if 200 <= status < 300 and "text/event-stream" in content_type:
            return SparkRayStream(headers=response_headers, lines=lines)
        # Not a stream: read the body (bounded) and turn it into a typed error.
        raw = b""
        try:
            for chunk in lines:
                raw += chunk
                if len(raw) > MAX_RESPONSE_BYTES:
                    break
        finally:
            close = getattr(lines, "close", None)
            if callable(close):
                close()
        payload = _decode_json(raw)
        if not 200 <= status < 300:
            raise self._api_error(status, response_headers, payload, capability="run_models")
        if isinstance(payload, Mapping) and payload.get("code") not in (None, 200):
            raise self._api_error(status, response_headers, payload, capability="run_models")
        raise SparkRayStreamError(
            f"expected text/event-stream, got {content_type or 'no content type'}",
            task_id=_header(response_headers, TASK_ID_HEADER),
        )

    # ── Media ─────────────────────────────────────────────────────────────

    def create_upload_url(self, *, content_type: str, byte_count: int) -> dict[str, Any]:
        """Request a presigned upload ticket for an exact number of bytes.

        Returns ``fileId``, ``uploadUrl``, ``method``, ``headers``, ``expiresAt`` and ``maxBytes``
        (the authoritative size ceiling). Not retried: a second ticket does not make the first one
        usable.
        """
        content_type = _require_identifier(content_type, "content_type")
        if isinstance(byte_count, bool) or not isinstance(byte_count, int) or byte_count < 1:
            raise ValueError("byte_count must be a positive integer")
        return self._request(  # type: ignore[no-any-return]
            "POST",
            f"{JOBS_PREFIX}/common/upload-url",
            body={"contentType": content_type, "bytes": byte_count},
            retryable=False,
            capability="run_models",
        )

    def commit_file(self, file_id: str) -> dict[str, Any]:
        """Verify an uploaded object and return ``uri`` (``sparkray://f/...``) for task input.

        409 means the uploaded bytes do not match the ticket.
        """
        encoded = urllib.parse.quote(_require_identifier(file_id, "file_id"), safe="")
        return self._request(  # type: ignore[no-any-return]
            "POST", f"{JOBS_PREFIX}/files/{encoded}/commit", capability="run_models"
        )

    def get_assets_usage(self) -> AssetsUsage:
        return self._request(  # type: ignore[no-any-return]
            "GET", f"{JOBS_PREFIX}/assets/usage", capability="read_assets",
        )

    def list_asset_entities(
        self, *, kind: str | None = None, cursor: str | None = None, limit: int | None = None
    ) -> AssetEntityList:
        path = _with_query(f"{JOBS_PREFIX}/assets/entities", {
            "kind": kind, "cursor": cursor, "limit": None if limit is None else str(limit),
        })
        return self._request("GET", path, capability="read_assets")  # type: ignore[no-any-return]

    def get_asset_entity(self, entity_id: str) -> AssetEntity:
        value = _require_identifier(entity_id, "entity_id")
        if value in (".", ".."):
            raise ValueError("invalid entity_id")
        path = f"{JOBS_PREFIX}/assets/entities/{urllib.parse.quote(value, safe='')}"
        return self._request("GET", path, capability="read_assets")  # type: ignore[no-any-return]

    def enhance_prompt(
        self, prompt: str, *, task_type: str | None = None, approach: str | None = None,
        look: str | None = None, model: str | None = None, locale: str | None = None,
        language: str | None = None, direction: str | None = None,
        idempotency_key: str | None = None,
    ) -> EnhancedPrompt:
        """Billable prompt rewrite. Not retried automatically.

        Every error carries the key that was used as ``idempotency_key``. After an unclear answer
        (``outcome_unknown``) send the same request again under it: a finished rewrite is returned
        without a second charge, while one that is still running or failed answers 409. Use a key
        for one request only: with another prompt or setting it answers 409 as well
        (SparkRayIdempotencyConflictError).
        """
        fields = {
            "prompt": _require_text(prompt, "prompt"), "task": task_type, "approach": approach,
            "look": look, "model": model, "locale": locale, "language": language,
            "direction": direction,
        }
        key = _idempotency_key(idempotency_key)
        outcome = _CreateOutcome()
        try:
            rewrite, _ = self._request_with_headers(
                "POST", f"{JOBS_PREFIX}/prompts/enhance", capability="run_models", retryable=False,
                body={k: v for k, v in fields.items() if v is not None},
                headers={"Idempotency-Key": key}, outcome=outcome,
                timeout_seconds=self._default_timeout(REWRITE_TIMEOUT_SECONDS),
            )
        except BaseException as error:
            _attach_rewrite(error, key, outcome)
            raise
        return rewrite  # type: ignore[no-any-return]

    def import_file(self, url: str, *, token: str | None = None) -> dict[str, Any]:
        """Import a remote weights file by URL; returns the same record as ``commit_file``.

        ``url`` is a direct public HTTP(S) URL to the file; a bare repository ID is not accepted.
        ``token`` is an optional access token, accepted only when the URL host is huggingface.co:
        it is sent as a Bearer header for this one download and never stored. A token with any
        other host is rejected (400). Not retried automatically.
        """
        body: dict[str, Any] = {"url": _require_text(url, "url")}
        if token is not None:
            body["token"] = _require_text(token, "token")
        return self._request(  # type: ignore[no-any-return]
            "POST", f"{JOBS_PREFIX}/files/import", body=body, retryable=False,
            capability="run_models",
        )

    def upload_bytes(self, data: bytes, *, content_type: str) -> dict[str, Any]:
        """Ticket, PUT and commit in one call; returns the commit record.

        Put the returned ``uri`` into the model input field that takes a file. Uploads are
        temporary; save a file to the asset library to keep it. When the PUT fails on the network
        the whole ticket flow is restarted once.
        """
        for attempt in range(2):
            ticket = self.create_upload_url(content_type=content_type, byte_count=len(data))
            max_bytes = ticket.get("maxBytes")
            if isinstance(max_bytes, int) and len(data) > max_bytes:
                raise SparkRayUploadError(
                    f"file of {len(data)} bytes exceeds the ticket limit of {max_bytes} bytes",
                    status=413,
                )
            try:
                self._put_bytes(
                    str(ticket["uploadUrl"]),
                    # Every ticket header goes out exactly as received: they are signed.
                    dict(ticket.get("headers") or {}),
                    data,
                    method=str(ticket.get("method") or "PUT"),
                )
            except (SparkRayTimeoutError, SparkRayConnectionError):
                if attempt == 0:
                    continue
                raise
            return self.commit_file(str(ticket["fileId"]))
        raise AssertionError("upload loop exited unexpectedly")

    def upload_file(self, path: str, *, content_type: str | None = None) -> dict[str, Any]:
        """Upload a local file, streaming bytes from disk when using the built-in transport.

        The content type is inferred from the file name when omitted.
        """
        resolved = content_type or content_type_for_path(path)
        byte_count = os.path.getsize(path)
        if byte_count < 1:
            raise ValueError(f"{path!r} is empty")
        if self._pool is not None and self.transport == self._pool.request:
            for attempt in range(2):
                ticket = self.create_upload_url(content_type=resolved, byte_count=byte_count)
                max_bytes = ticket.get("maxBytes")
                if isinstance(max_bytes, int) and byte_count > max_bytes:
                    raise SparkRayUploadError(
                        f"file of {byte_count} bytes exceeds the ticket limit of {max_bytes} bytes",
                        status=413,
                    )
                try:
                    with open(path, "rb") as handle:
                        self._put_stream(
                            str(ticket["uploadUrl"]),
                            dict(ticket.get("headers") or {}),
                            handle,
                            byte_count,
                            method=str(ticket.get("method") or "PUT"),
                        )
                except (SparkRayTimeoutError, SparkRayConnectionError):
                    if attempt == 0:
                        continue
                    raise
                return self.commit_file(str(ticket["fileId"]))
            raise AssertionError("upload loop exited unexpectedly")
        with open(path, "rb") as handle:
            data = handle.read()
        return self.upload_bytes(data, content_type=resolved)

    def create_download_url(
        self, task_id: str, key: str | None = None, *, download: bool | None = None
    ) -> dict[str, Any]:
        """Mint a short-lived link to one of a task's outputs: ``{key, url, expiresAt}``.

        Signed URLs are credentials: never persist or log them. 410 (SparkRayGoneError) means the
        output is no longer available.
        """
        body: dict[str, Any] = {"taskId": _require_identifier(task_id, "task_id")}
        if key is not None:
            body["key"] = _require_text(key, "key")
        if download is not None:
            body["download"] = bool(download)
        return self._request(  # type: ignore[no-any-return]
            "POST", f"{JOBS_PREFIX}/common/download-url", body=body, retryable=False,
            capability="read_tasks",
        )

    # ── Account ───────────────────────────────────────────────────────────

    def get_balance(self) -> dict[str, Any]:
        """``balance``, ``available``, ``held`` (decimal USD strings) and ``currency``."""
        return self._request(  # type: ignore[no-any-return]
            "GET", f"{JOBS_PREFIX}/chat/credit", capability="read_balance"
        )

    def get_usage(
        self,
        *,
        from_date: str | None = None,
        to_date: str | None = None,
        model: str | None = None,
        state: str | None = None,
        origin: str | None = None,
    ) -> dict[str, Any]:
        """Spend and call counts. ``from_date`` and ``to_date`` are UTC dates, both inclusive;
        the default is the last 30 days."""
        query = {
            "from": _optional_text(from_date, "from_date"),
            "to": _optional_text(to_date, "to_date"),
            "model": _optional_text(model, "model"),
            "state": _optional_text(state, "state"),
            "origin": _optional_text(origin, "origin"),
        }
        return self._request(  # type: ignore[no-any-return]
            "GET", _with_query(f"{JOBS_PREFIX}/usage", query), capability="read_usage"
        )

    # ── Transport ─────────────────────────────────────────────────────────

    def _put_bytes(
        self,
        url: str,
        headers: Mapping[str, str],
        data: bytes,
        *,
        method: str = "PUT",
    ) -> None:
        """Send the bytes to object storage. Not a SparkRay call: no Authorization header, no
        JSON. One attempt, on the upload timeout."""
        try:
            if self._pool is not None and self.transport == self._pool.request:
                status, _, _ = self._pool.request(
                    method,
                    url,
                    headers,
                    data,
                    self.upload_timeout_seconds,
                    accept_gzip=False,
                    idempotent=True,
                )
            else:
                status, _, _ = self.transport(
                    method, url, headers, data, self.upload_timeout_seconds
                )
        except TimeoutError as error:
            raise SparkRayTimeoutError(
                f"upload exceeded the local {self.upload_timeout_seconds}s timeout"
            ) from error
        except (OSError, http.client.HTTPException) as error:
            raise SparkRayConnectionError(f"presigned upload failed: {error}") from error
        if not 200 <= status < 300:
            raise SparkRayUploadError(
                f"presigned upload failed with HTTP {status}; the ticket headers must be sent "
                "unchanged and the body must be exactly the declared number of bytes",
                status=status,
            )

    def _put_stream(
        self,
        url: str,
        headers: Mapping[str, str],
        stream: IO[bytes],
        byte_count: int,
        *,
        method: str = "PUT",
    ) -> None:
        """Stream file bytes directly to object storage without buffering the file in RAM."""
        assert self._pool is not None
        try:
            status, _, _ = self._pool.request(
                method,
                url,
                headers,
                None,
                self.upload_timeout_seconds,
                body_stream=stream,
                content_length=byte_count,
                accept_gzip=False,
                idempotent=True,
            )
        except TimeoutError as error:
            raise SparkRayTimeoutError(
                f"upload exceeded the local {self.upload_timeout_seconds}s timeout"
            ) from error
        except (OSError, http.client.HTTPException) as error:
            raise SparkRayConnectionError(f"presigned upload failed: {error}") from error
        if not 200 <= status < 300:
            raise SparkRayUploadError(
                f"presigned upload failed with HTTP {status}; the ticket headers must be sent "
                "unchanged and the body must be exactly the declared number of bytes",
                status=status,
            )

    def _api_error(
        self,
        status: int,
        headers: Mapping[str, str],
        payload: object,
        *,
        capability: str | None = None,
        pricing: bool = False,
    ) -> SparkRayApiError:
        message: object = None
        code: object = None
        error_type: object = None
        param: object = None
        reason: str | None = None
        body_request_id: object = None
        if isinstance(payload, Mapping):
            body_request_id = payload.get("request_id")
            unified = payload.get("error")
            if isinstance(unified, Mapping):
                message = unified.get("message")
                code = unified.get("code")
                error_type = unified.get("type")
                param = unified.get("param")
                reason = _failure_reason(unified)
            else:
                code = payload.get("code")
                message = payload.get("msg")
                reason = _failure_reason(payload.get("data"))
        if isinstance(code, bool) or not isinstance(code, int | str):
            code = None
        text = message if isinstance(message, str) and message else (
            f"request failed with HTTP {status}"
        )
        effective = status if not 200 <= status < 300 else _status_from_code(code, status)
        cls = _error_class(effective, code, text, reason=reason, pricing=pricing)
        if cls is SparkRayMissingCapabilityError and capability:
            text = f"{text} (this API key lacks the {capability} permission)"
        return cls(
            text,
            status=status,
            code=code,
            error_type=error_type if isinstance(error_type, str) else None,
            request_id=_request_id(headers, body_request_id),
            retry_after_seconds=_parse_retry_after(
                _header(headers, "Retry-After"), now=self.wall_time
            ),
            reason=reason,
            param=param if isinstance(param, str) else None,
            capability=capability,
            task_id=_header(headers, TASK_ID_HEADER),
        )

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout_seconds: float | None = None,
        retryable: bool = True,
        capability: str | None = None,
        pricing: bool = False,
    ) -> Any:
        data, _ = self._request_with_headers(
            method,
            path,
            body=body,
            headers=headers,
            timeout_seconds=timeout_seconds,
            retryable=retryable,
            capability=capability,
            pricing=pricing,
        )
        return data

    def _request_with_headers(
        self,
        method: str,
        path: str,
        *,
        body: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout_seconds: float | None = None,
        retryable: bool = True,
        capability: str | None = None,
        pricing: bool = False,
        outcome: _CreateOutcome | None = None,
    ) -> tuple[Any, Mapping[str, str]]:
        """Send one logical request, retrying transient failures within one timeout budget.

        ``/v1/...`` paths answer bare JSON; ``/api/v1/...`` paths answer an envelope whose
        ``data`` is returned. Both error dialects become typed SparkRayApiError subclasses.
        ``outcome`` follows a paid create across its attempts.
        """
        request_headers = {
            "Accept": "application/json",
            "User-Agent": _user_agent(),
            "Authorization": f"Bearer {self.api_key}",
            **({"Content-Type": "application/json"} if body is not None else {}),
            **dict(headers or {}),
        }
        encoded_body = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        timeout = self.request_timeout_seconds if timeout_seconds is None else timeout_seconds
        request_deadline = self.monotonic() + timeout
        enveloped = path.startswith(f"{JOBS_PREFIX}/")
        url = f"{self.base_url}{path}"
        is_idempotent = (
            retryable
            or method.upper() in _IDEMPOTENT_METHODS
            or _header(request_headers, "Idempotency-Key") is not None
        )
        attempt = 0
        while True:
            remaining = request_deadline - self.monotonic()
            if remaining <= 0:
                raise SparkRayTimeoutError(f"request exceeded the local {timeout}s timeout")
            failure: SparkRayError
            if outcome is not None:
                outcome.sending()
            try:
                if self._pool is not None and self.transport == self._pool.request:
                    status, response_headers, raw = self._pool.request(
                        method,
                        url,
                        request_headers,
                        encoded_body,
                        remaining,
                        accept_gzip=True,
                        idempotent=is_idempotent,
                        on_resend=None if outcome is None else outcome.sending,
                    )
                else:
                    status, response_headers, raw = self.transport(
                        method, url, request_headers, encoded_body, remaining
                    )
            except TimeoutError as error:
                failure = SparkRayTimeoutError(f"request exceeded the local {timeout}s timeout")
                failure.__cause__ = error
            except (OSError, http.client.HTTPException) as error:
                failure = SparkRayConnectionError(f"network request failed: {error}")
                failure.__cause__ = error
            else:
                payload = _decode_json(raw)
                if outcome is not None:
                    answer = status
                    if enveloped and 200 <= status < 300 and isinstance(payload, Mapping):
                        # A failure envelope on HTTP 200: its business code is the answer.
                        answer = _status_from_code(payload.get("code"), status)
                    outcome.answered(answer, response_headers)
                if 200 <= status < 300:
                    if payload is _INVALID:
                        raise SparkRayApiError(
                            "response was not valid JSON",
                            status=status,
                            request_id=_request_id(response_headers),
                        )
                    if not enveloped:
                        return payload, response_headers
                    if isinstance(payload, Mapping) and payload.get("code") == 200:
                        if "data" not in payload:
                            raise SparkRayApiError(
                                "successful envelope omitted data",
                                status=status,
                                code=200,
                                request_id=_request_id(
                                    response_headers, payload.get("request_id")
                                ),
                            )
                        return payload["data"], response_headers
                failure = self._api_error(
                    status,
                    response_headers,
                    None if payload is _INVALID else payload,
                    capability=capability,
                    pricing=pricing,
                )
            if not (retryable and attempt < self.max_retries and _is_transient(failure)):
                raise failure
            retry_after = getattr(failure, "retry_after_seconds", None)
            left = request_deadline - self.monotonic()
            # A server that asks for a longer wait than we may spend gets its error handed back,
            # rather than a local timeout that buries what it said.
            if retry_after is not None and retry_after > min(MAX_RETRY_AFTER_SECONDS, left):
                raise failure
            delay = self._retry_delay(attempt, retry_after)
            if retry_after is not None:
                delay = min(delay, max(retry_after, left))
            else:
                delay = min(delay, max(0.0, left))
            self.sleep(delay)
            attempt += 1


_INVALID = object()


def _decode_json(raw: bytes) -> Any:
    if not raw:
        return _INVALID
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return _INVALID


class AsyncSparkRayClient(_Core):
    """Async counterpart of :class:`SparkRayClient`, with the same behavior and no dependencies.

    Each HTTP request runs on a dedicated bounded worker thread pool so it never starves the
    event loop's default executor; waiting, the guarded run, pagination and streaming are driven
    from the event loop with the same decisions as the sync client. Use
    ``async with AsyncSparkRayClient() as client:`` or call ``await client.aclose()``.
    """

    assets: AsyncSparkRayAssets

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str = API_BASE_URL,
        transport: Transport | None = None,
        stream_transport: StreamTransport | None = None,
        ssl_context: ssl.SSLContext | None = None,
        sleep: Callable[[float], None] | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        wall_time: Callable[[], float] = time.time,
        random_value: Callable[[], float] = random.random,
        request_timeout_seconds: float | None = None,
        upload_timeout_seconds: float = UPLOAD_TIMEOUT_SECONDS,
        stream_timeout_seconds: float = STREAM_IDLE_TIMEOUT_SECONDS,
        wait_timeout_seconds: float | None = None,
        max_retries: int = DEFAULT_MAX_RETRIES,
        max_workers: int = DEFAULT_ASYNC_MAX_WORKERS,
    ) -> None:
        if isinstance(max_workers, bool) or not isinstance(max_workers, int) or max_workers < 1:
            raise ValueError("max_workers must be a positive integer")
        self._sync = SparkRayClient(
            api_key=api_key,
            base_url=base_url,
            transport=transport,
            stream_transport=stream_transport,
            ssl_context=ssl_context,
            sleep=sleep or time.sleep,
            monotonic=monotonic,
            wall_time=wall_time,
            random_value=random_value,
            request_timeout_seconds=request_timeout_seconds,
            upload_timeout_seconds=upload_timeout_seconds,
            stream_timeout_seconds=stream_timeout_seconds,
            wait_timeout_seconds=wait_timeout_seconds,
            max_retries=max_retries,
        )
        # Polling sleeps on the event loop unless a custom sleep was injected (tests do).
        self._custom_sleep = sleep
        self.monotonic = monotonic
        self.wall_time = wall_time
        self.random_value = random_value
        self.request_timeout_seconds = self._sync.request_timeout_seconds
        self.wait_timeout_seconds = wait_timeout_seconds
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="sparkray-async"
        )
        self._closed = False
        self._executor_finalizer = weakref.finalize(self, self._executor.shutdown, False)
        self.assets = AsyncSparkRayAssets(self._sync.assets, _run=self._to_thread)

    async def _to_thread(self, func: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        if self._closed:
            raise RuntimeError("AsyncSparkRayClient is closed")
        loop = asyncio.get_running_loop()
        ctx = contextvars.copy_context()
        call = functools.partial(ctx.run, func, *args, **kwargs)
        return await loop.run_in_executor(self._executor, call)

    @property
    def base_url(self) -> str:
        return self._sync.base_url

    async def aclose(self) -> None:
        """Close pooled connections and shut down the dedicated worker executor without blocking
        the event loop."""
        if self._closed:
            return
        self._closed = True
        self._sync.close()
        self._executor.shutdown(wait=False)

    async def __aenter__(self) -> AsyncSparkRayClient:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    # ── Models ────────────────────────────────────────────────────────────

    async def list_model_ids(self) -> dict[str, Any]:
        return await self._to_thread(self._sync.list_model_ids)

    async def list_models(
        self,
        *,
        modality: str | None = None,
        provider: str | None = None,
        task: str | None = None,
        search: str | None = None,
        include_schema: bool | None = None,
        include_examples: bool | None = None,
    ) -> dict[str, Any]:
        return await self._to_thread(
            self._sync.list_models,
            modality=modality, provider=provider, task=task, search=search,
            include_schema=include_schema, include_examples=include_examples,
        )

    async def get_model(self, model: str) -> dict[str, Any]:
        return await self._to_thread(self._sync.get_model, model)

    # ── Tasks ─────────────────────────────────────────────────────────────

    async def quote_task(
        self, *, model: str, input_data: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        return await self._to_thread(self._sync.quote_task, model=model, input_data=input_data)

    async def create_task(
        self,
        *,
        model: str,
        input_data: Mapping[str, Any] | None = None,
        idempotency_key: str | None = None,
        expected_cost: str | Decimal | None = None,
        webhook_url: str | None = None,
        callback_url: str | None = None,
    ) -> dict[str, Any]:
        key = _idempotency_key(idempotency_key)
        return await self._create(
            key, self._sync.create_task,
            model=model, input_data=input_data, idempotency_key=key,
            expected_cost=expected_cost, webhook_url=webhook_url, callback_url=callback_url,
        )

    async def _create(
        self, key: str, create: Callable[..., Any], /, *args: Any,
        attach: Callable[[BaseException, str, _CreateOutcome], None] = _attach_create,
        **kwargs: Any,
    ) -> dict[str, Any]:
        try:
            return await self._to_thread(create, *args, **kwargs)  # type: ignore[no-any-return]
        except asyncio.CancelledError as error:
            # The worker thread is not interrupted: the request may still go through.
            outcome = _CreateOutcome()
            outcome.sending()
            attach(error, key, outcome)
            raise

    async def get_task(
        self, task_id: str, *, timeout_seconds: float | None = None
    ) -> dict[str, Any]:
        return await self._to_thread(
            self._sync.get_task, task_id, timeout_seconds=timeout_seconds
        )

    async def _poll_task(
        self, task_id: str, *, timeout_seconds: float | None = None
    ) -> tuple[dict[str, Any], float | None]:
        return await self._to_thread(
            self._sync._poll_task, task_id, timeout_seconds=timeout_seconds
        )

    async def list_tasks(
        self,
        *,
        from_date: str | None = None,
        to_date: str | None = None,
        state: str | Sequence[str] | None = None,
        model: str | Sequence[str] | None = None,
        task_id: str | None = None,
        q: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        return await self._to_thread(
            self._sync.list_tasks,
            from_date=from_date, to_date=to_date, state=state, model=model, task_id=task_id,
            q=q, limit=limit, cursor=cursor,
        )

    def iter_tasks(
        self,
        *,
        from_date: str | None = None,
        to_date: str | None = None,
        state: str | Sequence[str] | None = None,
        model: str | Sequence[str] | None = None,
        task_id: str | None = None,
        q: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Every matching task (``async for``), following ``next_cursor`` page by page."""
        _task_list_query(
            from_date=from_date, to_date=to_date, state=state, model=model, task_id=task_id,
            q=q, limit=limit, cursor=cursor,
        )

        async def pages() -> AsyncIterator[dict[str, Any]]:
            seen: set[str] = set()
            page_cursor = cursor
            while True:
                page = await self.list_tasks(
                    from_date=from_date, to_date=to_date, state=state, model=model,
                    task_id=task_id, q=q, limit=limit, cursor=page_cursor,
                )
                for item in page["data"]:
                    yield item
                page_cursor = _next_task_cursor(page, seen)
                if page_cursor is None:
                    return

        return pages()

    async def retry_task(
        self,
        task_id: str,
        idempotency_key: str | None = None,
        *,
        expected_cost: str | Decimal | None = None,
    ) -> dict[str, Any]:
        key = _idempotency_key(idempotency_key, 200)
        return await self._create(
            key, self._sync.retry_task, task_id, key, expected_cost=expected_cost
        )

    async def purge_task(self, task_id: str) -> dict[str, Any]:
        return await self._to_thread(self._sync.purge_task, task_id)

    async def wait_for_terminal(
        self,
        task_id: str,
        *,
        timeout_seconds: float | None = None,
        raise_on_failure: bool = False,
        interval: float | None = None,
        max_interval: float | None = None,
    ) -> dict[str, Any]:
        task_id = _require_identifier(task_id, "task_id")
        steps = self._wait_steps(
            task_id,
            timeout_seconds,
            raise_on_failure,
            interval=interval,
            max_interval=max_interval,
        )
        return await _drive_async(steps, self._perform)

    async def run(
        self,
        *,
        model: str,
        input_data: Mapping[str, Any] | None = None,
        max_cost_usd: UsdAmount,
        idempotency_key: str | None = None,
        webhook_url: str | None = None,
        wait: bool = True,
        timeout_seconds: float | None = None,
    ) -> dict[str, Any]:
        steps = self._run_steps(
            model=model, input_data=input_data, max_cost_usd=max_cost_usd,
            idempotency_key=idempotency_key, webhook_url=webhook_url, wait=wait,
            timeout_seconds=timeout_seconds,
        )
        return await _drive_async(steps, self._perform)

    async def run_batch(
        self, rows: Sequence[Mapping[str, Any]], *, max_total_cost_usd: UsdAmount,
        concurrency: int = 4, batch_id: str = "", retry_failed: bool = False,
        resume: Iterable[BatchRow | Mapping[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        """Async batch with a sliding concurrency pool. A cancelled quote stage cannot continue.

        Same rules as ``SparkRayClient.run_batch``; a CancelledError carries ``rows`` as well.
        """
        ceiling = _positive_usd(max_total_cost_usd, "max_total_cost_usd")
        jobs = _batch_jobs(_batch_rows(rows, concurrency, batch_id), resume, batch_id)
        errors: list[tuple[int, BaseException]] = []
        stopped = False

        async def prepare(job: _BatchJob) -> None:
            await _drive_async(self._batch_prepare_steps(job, retry_failed), self._perform)

        async def run_row(job: _BatchJob) -> None:
            job.result = await _drive_async(
                self._batch_row_steps(job, retry_failed), self._perform
            )

        async def work(
            remaining: Iterator[int],
            step: Callable[[_BatchJob], Coroutine[Any, Any, None]],
            stops: Callable[[_BatchJob, BaseException], bool],
        ) -> None:
            nonlocal stopped
            while not stopped:
                idx = next(remaining, None)
                if idx is None:
                    return
                try:
                    await step(jobs[idx])
                except BaseException as error:
                    jobs[idx].row.error = error
                    if isinstance(error, asyncio.CancelledError):
                        raise
                    errors.append((idx, error))
                    stopped = stopped or stops(jobs[idx], error)

        async def run_all(
            step: Callable[[_BatchJob], Coroutine[Any, Any, None]],
            stops: Callable[[_BatchJob, BaseException], bool],
        ) -> None:
            remaining = iter(range(len(jobs)))
            workers = min(concurrency, len(jobs))
            await asyncio.gather(*(work(remaining, step, stops) for _ in range(workers)))
            if errors:
                raise min(errors, key=lambda pair: pair[0])[1]

        try:
            await run_all(prepare, lambda job, error: True)
            _batch_guard(jobs, ceiling)
            await run_all(run_row, _stops_batch)
        except BaseException as error:
            _attach_batch(error, jobs)
            raise
        return [job.result for job in jobs if job.result is not None]

    async def download_outputs(
        self, task: Mapping[str, Any], directory: str | os.PathLike[str],
    ) -> list[Path]:
        return await self._to_thread(self._sync.download_outputs, task, directory)

    async def runBatch(
        self, rows: Sequence[Mapping[str, Any]], *, maxTotalCostUsd: UsdAmount,
        concurrency: int = 4, batchId: str = "", retryFailed: bool = False,
        resume: Iterable[BatchRow | Mapping[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        """Equivalent to run_batch with the TypeScript option names."""
        return await self.run_batch(
            rows, max_total_cost_usd=maxTotalCostUsd, concurrency=concurrency, batch_id=batchId,
            retry_failed=retryFailed, resume=resume,
        )

    downloadOutputs = download_outputs

    async def _perform(self, action: Action) -> Any:
        kind = action[0]
        if kind == "poll":
            return await self._poll_task(action[1], timeout_seconds=action[2])
        if kind == "get":
            return await self.get_task(action[1], timeout_seconds=action[2])
        if kind == "sleep":
            if self._custom_sleep is not None:
                await self._to_thread(self._custom_sleep, action[1])
            else:
                await asyncio.sleep(action[1])
            return None
        if kind == "quote":
            return await self.quote_task(**action[1])
        if kind == "create":
            return await self.create_task(**action[1])
        if kind == "create_row":
            return await self._create(
                action[1]["idempotency_key"], self._sync._create_task, action[2], **action[1]
            )
        raise AssertionError(f"unknown action {kind!r}")

    # ── Streaming ─────────────────────────────────────────────────────────

    async def stream(
        self, *, model: str, input_data: Mapping[str, Any] | None = None
    ) -> AsyncSparkRayStream:
        stream = await self._to_thread(self._sync.stream, model=model, input_data=input_data)
        return AsyncSparkRayStream(stream, _run=self._to_thread)

    # ── Media ─────────────────────────────────────────────────────────────

    async def create_upload_url(self, *, content_type: str, byte_count: int) -> dict[str, Any]:
        return await self._to_thread(
            self._sync.create_upload_url, content_type=content_type, byte_count=byte_count
        )

    async def commit_file(self, file_id: str) -> dict[str, Any]:
        return await self._to_thread(self._sync.commit_file, file_id)

    async def get_assets_usage(self) -> AssetsUsage:
        return await self._to_thread(self._sync.get_assets_usage)

    async def list_asset_entities(
        self, *, kind: str | None = None, cursor: str | None = None, limit: int | None = None
    ) -> AssetEntityList:
        return await self._to_thread(
            self._sync.list_asset_entities, kind=kind, cursor=cursor, limit=limit,
        )

    async def get_asset_entity(self, entity_id: str) -> AssetEntity:
        return await self._to_thread(self._sync.get_asset_entity, entity_id)

    async def enhance_prompt(
        self, prompt: str, *, task_type: str | None = None, approach: str | None = None,
        look: str | None = None, model: str | None = None, locale: str | None = None,
        language: str | None = None, direction: str | None = None,
        idempotency_key: str | None = None,
    ) -> EnhancedPrompt:
        key = _idempotency_key(idempotency_key)
        return await self._create(  # type: ignore[return-value]
            key, self._sync.enhance_prompt, prompt, attach=_attach_rewrite,
            task_type=task_type, approach=approach, look=look, model=model, locale=locale,
            language=language, direction=direction, idempotency_key=key,
        )

    async def import_file(self, url: str, *, token: str | None = None) -> dict[str, Any]:
        return await self._to_thread(self._sync.import_file, url, token=token)

    async def upload_bytes(self, data: bytes, *, content_type: str) -> dict[str, Any]:
        return await self._to_thread(self._sync.upload_bytes, data, content_type=content_type)

    async def upload_file(self, path: str, *, content_type: str | None = None) -> dict[str, Any]:
        return await self._to_thread(self._sync.upload_file, path, content_type=content_type)

    async def create_download_url(
        self, task_id: str, key: str | None = None, *, download: bool | None = None
    ) -> dict[str, Any]:
        return await self._to_thread(
            self._sync.create_download_url, task_id, key, download=download
        )

    # ── Account ───────────────────────────────────────────────────────────

    async def get_balance(self) -> dict[str, Any]:
        return await self._to_thread(self._sync.get_balance)

    async def get_usage(
        self,
        *,
        from_date: str | None = None,
        to_date: str | None = None,
        model: str | None = None,
        state: str | None = None,
        origin: str | None = None,
    ) -> dict[str, Any]:
        return await self._to_thread(
            self._sync.get_usage,
            from_date=from_date, to_date=to_date, model=model, state=state, origin=origin,
        )
