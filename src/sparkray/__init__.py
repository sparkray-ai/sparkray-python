"""Official SparkRay client for Python.

The public surface is re-exported here, so ``from sparkray import SparkRayClient``
is the only import most programs need.
"""

from ._client import (
    ACTIVE_STATES,
    API_BASE_URL,
    ASSET_ERROR_REASONS,
    ASSET_SORTS,
    ASSET_URI_PREFIX,
    TERMINAL_STATES,
    SparkRayApiError,
    SparkRayAssetCharacters,
    SparkRayAssets,
    AsyncSparkRayClient,
    SparkRayClient,
    SparkRayTimeoutError,
    SparkRayUploadError,
    SparkRayWebhookError,
    compute_webhook_signature,
    is_asset_error_reason,
    is_terminal,
    output_assets,
    output_text,
    output_transcript,
    verify_webhook,
)

__all__ = [
    "ACTIVE_STATES",
    "API_BASE_URL",
    "ASSET_ERROR_REASONS",
    "ASSET_SORTS",
    "ASSET_URI_PREFIX",
    "TERMINAL_STATES",
    "SparkRayApiError",
    "SparkRayAssetCharacters",
    "SparkRayAssets",
    "AsyncSparkRayClient",
    "SparkRayClient",
    "SparkRayTimeoutError",
    "compute_webhook_signature",
    "SparkRayUploadError",
    "SparkRayWebhookError",
    "is_asset_error_reason",
    "is_terminal",
    "output_assets",
    "output_text",
    "output_transcript",
    "verify_webhook",
]

# _client.py is the single source of the version; this only re-exports it, and pyproject reads it
# from there too. Writing it in two places guarantees drift, and the symptom - a PyPI version that
# disagrees with __version__ - is among the most misleading things to debug.
from ._client import __version__ as __version__
