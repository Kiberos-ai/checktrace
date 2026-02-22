"""
Script: logger.py
Created: 2026-02-10
Purpose: CheckpointLogger for distributed tracing with entry/exit markers
Keywords: logging, checkpoint, trace, correlation, redaction
Status: active
Prerequisites:
  - config.py (CheckTraceConfig, get_config, is_initialized)
  - context.py (get_correlation_id)
  - client.py (TraceEntry, send_trace)
Changelog:
  - 2026-02-10: Initial version - LogLevel, CheckpointLogger, module functions
See-Also: .claude/CLAUDE.md ##Управление скриптами
"""

from __future__ import annotations

import random
import string
import sys
import time
from enum import Enum
from typing import Any, Dict, Optional

from .client import TraceEntry, send_trace
from .config import get_config, is_initialized
from .context import get_correlation_id


# =============================================================================
# Log Levels
# =============================================================================


class LogLevel(Enum):
    """Log level enumeration matching proto_logger format."""

    TRC = "TRC"  # Trace - extremely detailed
    DBG = "DBG"  # Debug - development info
    INFO = "INFO"  # Informational
    WARN = "WARN"  # Warning - potential issues
    ERR = "ERR"  # Error - failures


# =============================================================================
# Sensitive Keys (CR-04: Auto-redaction)
# =============================================================================

# Default sensitive keys to redact from logged data
_DEFAULT_REDACT_KEYS = frozenset(
    {"jwt", "token", "password", "api_key", "secret", "apikey", "api-key"}
)


# =============================================================================
# CheckpointLogger Class
# =============================================================================


class CheckpointLogger:
    """Logger for checkpoint tracing with correlation ID support.

    Produces distributed tracing logs with entry/exit markers:
        [corr_id] -> REST:/api/agents {data}
        [corr_id] <- WS:spawn_ack {result}

    Correlation IDs are retrieved from ContextVar via get_correlation_id().
    Traces are sent to TraceHub via client.send_trace().

    Critical Requirements:
        - CR-04: Auto-redact sensitive keys (jwt, token, password, api_key, secret)
        - CN-04: Must NOT log sensitive data

    Usage:
        from checktrace.logger import get_checkpoint_logger
        from checktrace.context import set_correlation_id

        set_correlation_id("api-a1b2c3d4")

        log = get_checkpoint_logger("MA")
        log.checkpoint_entry("REST", "/api/agents", data={"binding_id": "123"})
        # ... do work ...
        log.checkpoint_exit("REST", "/api/agents", result={"status": "ok"})
    """

    def __init__(self, source_id: str):
        """Initialize checkpoint logger.

        Args:
            source_id: 2-letter uppercase source identifier (e.g., "MA", "BK")
        """
        self.source_id = source_id.upper()[:2].ljust(2, "X")

    def _suffix(self, length: int = 3) -> str:
        """Generate random suffix for trace identification.

        Args:
            length: Length of suffix (default 3)

        Returns:
            Random string of letters and digits
        """
        chars = string.ascii_letters + string.digits
        return "".join(random.choices(chars, k=length))

    def _get_redact_keys(self) -> frozenset[str]:
        """Get the set of keys to redact.

        Returns config.redact_keys if initialized, else default set.

        Returns:
            Frozenset of sensitive key names (lowercase, normalized)
        """
        if is_initialized():
            config = get_config()
            # Normalize config keys to lowercase without separators
            return frozenset(
                k.lower().replace("_", "").replace("-", "") for k in config.redact_keys
            )
        return _DEFAULT_REDACT_KEYS

    def _redact_sensitive(self, data: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        """Redact sensitive fields from data dictionary.

        Implements CR-04: Auto-redact keys matching jwt, token, password,
        api_key, secret (case-insensitive, ignores underscores/hyphens).

        Args:
            data: Dictionary to redact (may be None)

        Returns:
            Copy of data with sensitive values replaced by '[REDACTED]', or None
        """
        if data is None:
            return None

        if not isinstance(data, dict):
            return data

        redact_keys = self._get_redact_keys()
        redacted = {}

        for key, value in data.items():
            # Normalize key for comparison
            key_lower = key.lower().replace("_", "").replace("-", "")
            # Check if any sensitive key is contained in the field name
            if any(sensitive in key_lower for sensitive in redact_keys):
                redacted[key] = "[REDACTED]"
            elif isinstance(value, dict):
                redacted[key] = self._redact_sensitive(value)
            else:
                redacted[key] = value

        return redacted

    def _format_data(self, data: Optional[Dict[str, Any]]) -> str:
        """Format data dictionary for log output.

        Args:
            data: Dictionary to format (may be None)

        Returns:
            Formatted string like ' {key="value", num=123}' or empty string
        """
        if data is None:
            return ""
        redacted = self._redact_sensitive(data)
        if not redacted:
            return ""
        # Simple key=value format for compact logging
        pairs = []
        for k, v in redacted.items():
            if isinstance(v, str):
                pairs.append(f'{k}="{v}"')
            else:
                pairs.append(f"{k}={v}")
        return " {" + ", ".join(pairs) + "}"

    def _is_enabled(self) -> bool:
        """Check if checkpoint tracing is enabled.

        Returns:
            True if tracing is initialized and enabled, False otherwise
        """
        if not is_initialized():
            return False
        try:
            config = get_config()
            return config.enabled
        except Exception:
            return False

    def _should_console_output(self) -> bool:
        """Check if console output is enabled.

        Returns:
            True if console output is enabled, False otherwise
        """
        if not is_initialized():
            return False
        try:
            config = get_config()
            return config.console_output
        except Exception:
            return False

    def checkpoint_entry(
        self,
        operation: str,
        endpoint: str,
        data: Optional[Dict[str, Any]] = None,
    ) -> Optional[str]:
        """Log checkpoint entry (start of operation).

        Args:
            operation: Operation type (e.g., "REST", "WS", "RPC", "CALL")
            endpoint: Endpoint or method name (e.g., "/api/agents", "spawn_ack")
            data: Optional data to log (sensitive fields will be redacted)

        Returns:
            Suffix string for trace identification, or None if tracing disabled

        Example:
            log.checkpoint_entry("REST", "/api/agents", {"binding_id": "123"})
            # Output: [corr_id] -> REST:/api/agents {binding_id="123"}
        """
        if not self._is_enabled():
            return None

        corr_id = get_correlation_id() or "-"
        suffix = self._suffix()
        timestamp_ms = int(time.time() * 1000)
        redacted_data = self._redact_sensitive(data)
        data_str = self._format_data(data)
        msg = f"[{corr_id}] -> {operation}:{endpoint}{data_str}"

        # Console output
        if self._should_console_output():
            print(f"[{self.source_id}:{suffix}] {msg}", file=sys.stderr)

        # Send to TraceHub
        entry = TraceEntry(
            source_id=self.source_id,
            correlation_id=corr_id,
            timestamp=timestamp_ms,
            suffix=suffix,
            direction="->",
            operation=operation,
            endpoint=endpoint,
            data=redacted_data,
            raw_line=msg,
        )
        send_trace(entry)

        return suffix

    def checkpoint_exit(
        self,
        operation: str,
        endpoint: str,
        result: Optional[Dict[str, Any]] = None,
    ) -> Optional[str]:
        """Log checkpoint exit (end of operation).

        Args:
            operation: Operation type (e.g., "REST", "WS", "RPC", "CALL")
            endpoint: Endpoint or method name (e.g., "/api/agents", "spawn_ack")
            result: Optional result to log (sensitive fields will be redacted)

        Returns:
            Suffix string for trace identification, or None if tracing disabled

        Example:
            log.checkpoint_exit("WS", "spawn_ack", {"vm_id": "vm-123"})
            # Output: [corr_id] <- WS:spawn_ack {vm_id="vm-123"}
        """
        if not self._is_enabled():
            return None

        corr_id = get_correlation_id() or "-"
        suffix = self._suffix()
        timestamp_ms = int(time.time() * 1000)
        redacted_result = self._redact_sensitive(result)
        data_str = self._format_data(result)
        msg = f"[{corr_id}] <- {operation}:{endpoint}{data_str}"

        # Console output
        if self._should_console_output():
            print(f"[{self.source_id}:{suffix}] {msg}", file=sys.stderr)

        # Send to TraceHub
        entry = TraceEntry(
            source_id=self.source_id,
            correlation_id=corr_id,
            timestamp=timestamp_ms,
            suffix=suffix,
            direction="<-",
            operation=operation,
            endpoint=endpoint,
            data=redacted_result,
            raw_line=msg,
        )
        send_trace(entry)

        return suffix


# =============================================================================
# Logger Registry and Factory
# =============================================================================

# Cache of checkpoint loggers by source ID
_checkpoint_loggers: Dict[str, CheckpointLogger] = {}

# Default source ID for module-level functions
_DEFAULT_SOURCE_ID = "XX"


def get_checkpoint_logger(source_id: str) -> CheckpointLogger:
    """Get or create a checkpoint logger for the given source ID.

    Loggers are cached by source ID for reuse.

    Args:
        source_id: 2-letter source identifier (e.g., "MA", "BK", "WK")

    Returns:
        CheckpointLogger instance

    Example:
        log = get_checkpoint_logger("MA")  # Manager API
        log = get_checkpoint_logger("BK")  # Backend
    """
    source_id = source_id.upper()[:2]

    if source_id in _checkpoint_loggers:
        return _checkpoint_loggers[source_id]

    logger = CheckpointLogger(source_id)
    _checkpoint_loggers[source_id] = logger
    return logger


# =============================================================================
# Module-level Convenience Functions
# =============================================================================


def checkpoint_entry(
    operation: str,
    endpoint: str,
    data: Optional[Dict[str, Any]] = None,
) -> Optional[str]:
    """Log checkpoint entry using default logger.

    Convenience function that uses a default logger with source ID from config
    or 'XX' if not initialized.

    Args:
        operation: Operation type (e.g., "REST", "WS", "RPC")
        endpoint: Endpoint or method name
        data: Optional data to log (sensitive fields will be redacted)

    Returns:
        Suffix string for trace identification, or None if tracing disabled
    """
    source_id = _DEFAULT_SOURCE_ID
    if is_initialized():
        try:
            source_id = get_config().default_source_id
        except Exception:
            pass
    logger = get_checkpoint_logger(source_id)
    return logger.checkpoint_entry(operation, endpoint, data)


def checkpoint_exit(
    operation: str,
    endpoint: str,
    result: Optional[Dict[str, Any]] = None,
) -> Optional[str]:
    """Log checkpoint exit using default logger.

    Convenience function that uses a default logger with source ID from config
    or 'XX' if not initialized.

    Args:
        operation: Operation type (e.g., "REST", "WS", "RPC")
        endpoint: Endpoint or method name
        result: Optional result to log (sensitive fields will be redacted)

    Returns:
        Suffix string for trace identification, or None if tracing disabled
    """
    source_id = _DEFAULT_SOURCE_ID
    if is_initialized():
        try:
            source_id = get_config().default_source_id
        except Exception:
            pass
    logger = get_checkpoint_logger(source_id)
    return logger.checkpoint_exit(operation, endpoint, result)


# =============================================================================
# Testing Helper
# =============================================================================


def _reset_loggers_for_testing() -> None:
    """Reset logger cache for testing purposes only.

    WARNING: This function is intended ONLY for use in tests.
    Do not call this in production code.
    """
    global _checkpoint_loggers
    _checkpoint_loggers = {}


# =============================================================================
# Exports
# =============================================================================

__all__ = [
    "LogLevel",
    "CheckpointLogger",
    "get_checkpoint_logger",
    "checkpoint_entry",
    "checkpoint_exit",
]


# =============================================================================
# Self-Test
# =============================================================================

if __name__ == "__main__":
    from .config import CheckTraceConfig, init_tracing, _reset_for_testing
    from .context import set_correlation_id

    print("CheckpointLogger Self-Test")
    print("=" * 50)

    # Test 1: Without initialization (should return None)
    print("\n1. Without init_tracing (should return None):")
    result = checkpoint_entry("REST", "/test")
    print(f"   checkpoint_entry returned: {result}")

    # Test 2: Initialize and test
    print("\n2. With init_tracing:")
    _reset_for_testing()
    config = CheckTraceConfig(
        tracehub_url="http://localhost:8099",
        enabled=True,
        console_output=True,
        default_source_id="TS",
    )
    init_tracing(config)

    set_correlation_id("test-12345678")

    log = get_checkpoint_logger("MA")
    print("   Entry:")
    log.checkpoint_entry("REST", "/api/agents", {"binding_id": "123"})
    print("   Exit:")
    log.checkpoint_exit("REST", "/api/agents", {"status": "ok"})

    # Test 3: Sensitive data redaction
    print("\n3. Sensitive data redaction:")
    log.checkpoint_entry(
        "AUTH",
        "/login",
        {
            "user": "testuser",
            "password": "secret123",
            "jwt_token": "eyJhbGc...",
            "api_key": "sk-1234",
            "normal_field": "visible",
            "nested": {"secret_value": "hidden", "public": "shown"},
        },
    )

    # Test 4: Disabled tracing
    print("\n4. With disabled tracing:")
    _reset_for_testing()
    _reset_loggers_for_testing()
    config_disabled = CheckTraceConfig(
        tracehub_url="http://localhost:8099",
        enabled=False,
    )
    init_tracing(config_disabled)
    result = checkpoint_entry("REST", "/test")
    print(f"   checkpoint_entry returned: {result}")

    print("\n" + "=" * 50)
    print("CheckpointLogger Self-Test Complete")
