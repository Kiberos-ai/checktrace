"""
checktrace - Python SDK for distributed tracing via TraceHub.

This SDK provides config-driven checkpoint logging with automatic
correlation ID propagation for distributed systems debugging.

Usage:
    from checktrace import CheckTraceConfig, init_tracing, checkpoint

    config = CheckTraceConfig(
        tracehub_url="http://tracehub:8099",
        project_name="myapp",
        default_source_id="MA",
    )
    init_tracing(config)

    @checkpoint("MA", "process_request")
    async def process_request(data: dict):
        return {"status": "ok"}

Environment Variables:
    CHECKTRACE_TRACEHUB_URL: TraceHub server URL (e.g., http://tracehub:8099)
    CHECKTRACE_PROJECT_NAME: Project identifier for trace grouping
    CHECKTRACE_DEFAULT_SOURCE_ID: 2-char source layer code (e.g., MA, SV)
    CHECKTRACE_ENABLED: Enable/disable tracing (default: true)
    CHECKTRACE_DEBUG: Enable debug logging (default: false)

Middleware:
    For FastAPI/Starlette, install with [middleware] extra and use:

    from checktrace import CheckpointMiddleware
    app.add_middleware(CheckpointMiddleware)
"""

__version__ = "0.3.0"

# =============================================================================
# Config Exports
# =============================================================================
# =============================================================================
# Client Exports (TraceHub HTTP client)
# =============================================================================
from .client import (
    TraceEntry,
    TraceHubClient,
    TraceHubQueryClient,
    get_client,
    is_tracehub_enabled,
    send_trace,
    should_trace,
)
from .config import (
    CheckTraceConfig,
    CheckTraceError,
    get_config,
    init_tracing,
    is_initialized,
)

# =============================================================================
# Context Exports (ContextVar-based correlation ID)
# =============================================================================
from .context import (
    correlation_context,
    correlation_id,
    generate_correlation_id,
    get_correlation_id,
    set_correlation_id,
)

# =============================================================================
# Decorator Exports
# =============================================================================
from .decorators import checkpoint

# =============================================================================
# Logger Exports
# =============================================================================
from .logger import (
    CheckpointLogger,
    LogLevel,
    checkpoint_entry,
    checkpoint_exit,
    get_checkpoint_logger,
)

# =============================================================================
# Middleware Exports (optional - requires starlette)
# =============================================================================
from .middleware import (
    CORRELATION_ID_HEADER,
    STARLETTE_AVAILABLE,
    CheckpointMiddleware,
)
from .session_detect import detect_session_id, update_pid_session_map

# =============================================================================
# Subscription & Session Detection Exports
# =============================================================================
from .subscriptions import SubscriptionRegistry

# =============================================================================
# Public API
# =============================================================================
__all__ = [
    # Version
    "__version__",
    # Config
    "CheckTraceConfig",
    "CheckTraceError",
    "init_tracing",
    "get_config",
    "is_initialized",
    # Context
    "correlation_id",
    "set_correlation_id",
    "get_correlation_id",
    "generate_correlation_id",
    "correlation_context",
    # Logger
    "CheckpointLogger",
    "LogLevel",
    "get_checkpoint_logger",
    "checkpoint_entry",
    "checkpoint_exit",
    # Decorator
    "checkpoint",
    # Client
    "TraceEntry",
    "TraceHubClient",
    "TraceHubQueryClient",
    "get_client",
    "send_trace",
    "is_tracehub_enabled",
    "should_trace",
    # Subscriptions & Session
    "SubscriptionRegistry",
    "detect_session_id",
    "update_pid_session_map",
    # Middleware
    "CheckpointMiddleware",
    "CORRELATION_ID_HEADER",
    "STARLETTE_AVAILABLE",
]
