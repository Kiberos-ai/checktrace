"""
Script: context.py
Created: 2026-02-10
Purpose: ContextVar-based correlation ID management for async-safe propagation
Keywords: contextvars, correlation_id, async, tracing
Status: active
Prerequisites:
  - Python 3.11+
Changelog:
  - 2026-02-10: Initial version with ContextVar, get/set, generate, and context manager
See-Also: .claude/CLAUDE.md ##Управление скриптами
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar, Token
from typing import Generator
from uuid import uuid4


# =============================================================================
# Module-level ContextVar (CR-03: async-safe propagation)
# =============================================================================

# Module-level ContextVar for correlation ID propagation across async boundaries
correlation_id: ContextVar[str] = ContextVar('correlation_id', default='')


# =============================================================================
# Core Functions
# =============================================================================

def set_correlation_id(corr_id: str) -> Token[str]:
    """
    Set the correlation ID in current async context.

    Args:
        corr_id: The correlation ID to set

    Returns:
        Token that can be used to reset to previous value
    """
    return correlation_id.set(corr_id)


def get_correlation_id() -> str:
    """
    Get the current correlation ID.

    Returns:
        Current correlation ID, or empty string if not set
    """
    return correlation_id.get()


def generate_correlation_id(prefix: str = "") -> str:
    """
    Generate a new correlation ID.

    Format: {prefix}-{8_hex_chars} if prefix provided, else just {8_hex_chars}

    Args:
        prefix: Optional prefix for the correlation ID

    Returns:
        Generated correlation ID (e.g., "api-a1b2c3d4" or "a1b2c3d4")
    """
    hex_suffix = uuid4().hex[:8]
    if prefix:
        return f"{prefix}-{hex_suffix}"
    return hex_suffix


# =============================================================================
# Context Manager
# =============================================================================

@contextmanager
def correlation_context(corr_id: str) -> Generator[str, None, None]:
    """
    Context manager for correlation ID scope.

    Sets correlation ID on entry, restores previous value on exit.

    Args:
        corr_id: The correlation ID to use within this context

    Yields:
        The correlation ID that was set

    Example:
        with correlation_context("req-12345678"):
            # correlation_id is "req-12345678" here
            await process_request()
        # correlation_id is restored to previous value
    """
    token = set_correlation_id(corr_id)
    try:
        yield corr_id
    finally:
        correlation_id.reset(token)


__all__ = [
    'correlation_id',
    'set_correlation_id',
    'get_correlation_id',
    'generate_correlation_id',
    'correlation_context',
]
