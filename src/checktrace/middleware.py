"""
Script: middleware.py
Created: 2026-02-10
Purpose: FastAPI/Starlette middleware for automatic correlation ID handling and request tracing
Keywords: middleware, correlation, fastapi, starlette, tracing
Status: active
Prerequisites:
  - context.py (set_correlation_id, generate_correlation_id)
  - logger.py (get_checkpoint_logger)
  - config.py (get_config, is_initialized)
  - starlette (optional, via [middleware] extra)
Changelog:
  - 2026-02-10: Initial version - CheckpointMiddleware for HTTP request tracing
See-Also: .claude/CLAUDE.md ##Управление скриптами
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Callable, Optional

from .config import get_config, is_initialized
from .context import generate_correlation_id, set_correlation_id
from .logger import get_checkpoint_logger

# =============================================================================
# Header Constant (DB-02)
# =============================================================================

# Header name for correlation ID propagation (NOT W3C traceparent)
CORRELATION_ID_HEADER = "X-Correlation-ID"


# =============================================================================
# Optional Starlette Import (CN-05)
# =============================================================================

# CN-05: Starlette NOT required for basic usage - optional import
try:
    from starlette.middleware.base import BaseHTTPMiddleware
    from starlette.requests import Request
    from starlette.responses import Response

    STARLETTE_AVAILABLE = True
except ImportError:
    STARLETTE_AVAILABLE = False
    # Dummy classes for type hints when starlette not installed
    if TYPE_CHECKING:
        from starlette.middleware.base import BaseHTTPMiddleware
        from starlette.requests import Request
        from starlette.responses import Response
    else:
        BaseHTTPMiddleware = object  # type: ignore[misc, assignment]
        Request = object  # type: ignore[misc, assignment]
        Response = object  # type: ignore[misc, assignment]


# =============================================================================
# CheckpointMiddleware
# =============================================================================


class CheckpointMiddleware(BaseHTTPMiddleware):  # type: ignore[misc]
    """
    Middleware for automatic correlation ID handling and request checkpoint tracing.

    Features:
    - Extracts X-Correlation-ID from incoming request headers
    - Generates new correlation ID if not present (format: {source_id.lower()}-{8_hex})
    - Sets correlation_id via ContextVar for downstream logging
    - Adds X-Correlation-ID to response headers for client tracing
    - Logs request entry/exit with path, method, status, and duration

    Log format:
        [MA:xyz] [corr_id] -> REST:GET /api/agents {path="/api/agents", method="GET"}
        [MA:xyz] [corr_id] <- REST:GET /api/agents {status=200, duration_ms=15}

    Usage:
        from fastapi import FastAPI
        from checktrace.middleware import CheckpointMiddleware

        app = FastAPI()
        app.add_middleware(CheckpointMiddleware, source_id="MA")

    Note:
        Requires starlette to be installed. Install with:
            pip install checktrace[middleware]

    Args:
        app: The ASGI application to wrap
        source_id: 2-letter source identifier for logs (uses config.default_source_id if None)
    """

    def __init__(self, app, source_id: Optional[str] = None):
        """
        Initialize checkpoint middleware.

        Args:
            app: The ASGI application to wrap
            source_id: 2-letter source identifier for checkpoint logs.
                       If None, uses config.default_source_id or "XX"
        """
        if not STARLETTE_AVAILABLE:
            raise ImportError(
                "starlette is required for CheckpointMiddleware. "
                "Install with: pip install checktrace[middleware]"
            )

        super().__init__(app)

        # Determine source_id: explicit > config > default
        if source_id is not None:
            self.source_id = source_id.upper()[:2]
        elif is_initialized():
            self.source_id = get_config().default_source_id
        else:
            self.source_id = "XX"

        self.logger = get_checkpoint_logger(self.source_id)

    async def dispatch(
        self, request: Request, call_next: Callable[[Request], Response]
    ) -> Response:
        """
        Process the request with correlation ID handling and checkpoint logging.

        1. Extract or generate correlation ID
        2. Set correlation ID in ContextVar
        3. Log request entry (if tracing enabled)
        4. Process request
        5. Log request exit (if tracing enabled)
        6. Add correlation ID to response headers

        Args:
            request: The incoming HTTP request
            call_next: The next middleware/handler in the chain

        Returns:
            The HTTP response with X-Correlation-ID header

        Raises:
            Exception: Re-raises any exception from downstream handlers
        """
        # Extract correlation ID from header or generate new one
        correlation_id_value = request.headers.get(CORRELATION_ID_HEADER)
        if not correlation_id_value:
            # Generate: {source_id.lower()}-{8_hex}
            correlation_id_value = generate_correlation_id(self.source_id.lower())

        # Set correlation ID in ContextVar for downstream logging
        set_correlation_id(correlation_id_value)

        # Build operation identifier
        method = request.method
        path = request.url.path
        operation = f"{method} {path}"

        # Log request entry
        self.logger.checkpoint_entry(
            "REST",
            operation,
            {"path": path, "method": method},
        )

        # Record start time for duration calculation
        start_time = time.perf_counter()

        # Process request
        try:
            response = await call_next(request)
            duration_ms = int((time.perf_counter() - start_time) * 1000)

            # Log request exit with success
            self.logger.checkpoint_exit(
                "REST",
                operation,
                {"status": response.status_code, "duration_ms": duration_ms},
            )

            # Add correlation ID to response headers
            response.headers[CORRELATION_ID_HEADER] = correlation_id_value

            return response

        except Exception as exc:
            duration_ms = int((time.perf_counter() - start_time) * 1000)

            # Log request exit with error
            self.logger.checkpoint_exit(
                "REST",
                operation,
                {
                    "error": type(exc).__name__,
                    "message": str(exc)[:200],
                    "duration_ms": duration_ms,
                },
            )

            # Re-raise the exception for proper error handling
            raise


# =============================================================================
# Exports
# =============================================================================

__all__ = [
    "CORRELATION_ID_HEADER",
    "STARLETTE_AVAILABLE",
    "CheckpointMiddleware",
]
