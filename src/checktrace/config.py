"""
Script: config.py
Created: 2026-02-10
Purpose: Configuration management for CheckTrace SDK
Keywords: config, tracing, settings, initialization
Status: active
Changelog:
  - 2026-02-10: Initial version - CheckTraceConfig, init_tracing, global state
See-Also: .claude/CLAUDE.md ##Управление скриптами
"""

from __future__ import annotations

import os
from typing import Optional

from pydantic import Field
from pydantic_settings import BaseSettings


class CheckTraceError(Exception):
    """Base exception class for CheckTrace SDK errors."""

    pass


class CheckTraceConfig(BaseSettings):
    """Configuration for CheckTrace SDK.

    Can be initialized directly with parameters or loaded from environment
    variables using the from_env() classmethod.

    Attributes:
        tracehub_url: TraceHub server URL (required)
        tracehub_secret: Authentication secret for TraceHub
        project_name: Project identifier for trace grouping
        default_source_id: 2-letter source code for checkpoints
        enabled: Master toggle for tracing (False disables all tracing)
        batch_size: Number of traces to batch before sending
        flush_interval: Seconds between automatic flushes
        timeout: HTTP request timeout in seconds
        retry_count: Number of retry attempts for failed requests
        redact_keys: List of keys whose values should be redacted in traces
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR)
        console_output: Whether to output traces to console
    """

    tracehub_url: str = Field(
        ...,
        description="TraceHub server URL (required)",
    )
    tracehub_secret: str = Field(
        default="",
        description="Authentication secret for TraceHub",
    )
    project_name: str = Field(
        default="default",
        description="Project identifier for trace grouping",
    )
    default_source_id: str = Field(
        default="XX",
        description="2-letter source code for checkpoints",
        min_length=2,
        max_length=2,
    )
    enabled: bool = Field(
        default=True,
        description="Master toggle for tracing",
    )
    batch_size: int = Field(
        default=10,
        description="Number of traces to batch before sending",
        ge=1,
    )
    flush_interval: float = Field(
        default=1.0,
        description="Seconds between automatic flushes",
        gt=0,
    )
    timeout: float = Field(
        default=5.0,
        description="HTTP request timeout in seconds",
        gt=0,
    )
    retry_count: int = Field(
        default=2,
        description="Number of retry attempts for failed requests",
        ge=0,
    )
    redact_keys: list[str] = Field(
        default_factory=lambda: ["jwt", "token", "password", "api_key", "secret"],
        description="Keys whose values should be redacted in traces",
    )
    log_level: str = Field(
        default="INFO",
        description="Logging level",
    )
    console_output: bool = Field(
        default=True,
        description="Whether to output traces to console",
    )
    adaptive_tracing: bool = Field(
        default=False,
        description="Enable adaptive tracing (poll TracHub for config)",
    )

    model_config = {
        "env_prefix": "",
        "extra": "ignore",
    }

    @classmethod
    def from_env(cls) -> CheckTraceConfig:
        """Create configuration from environment variables.

        Environment variable mapping:
            - TRACEHUB_URL -> tracehub_url
            - TRACEHUB_SECRET -> tracehub_secret
            - CHECKTRACE_PROJECT -> project_name
            - CHECKTRACE_SOURCE_ID -> default_source_id
            - CHECKPOINT_TRACING -> enabled (truthy: "1", "true", "yes", "on")
            - CHECKTRACE_BATCH_SIZE -> batch_size
            - CHECKTRACE_FLUSH_INTERVAL -> flush_interval
            - CHECKTRACE_TIMEOUT -> timeout
            - CHECKTRACE_RETRY_COUNT -> retry_count
            - CHECKTRACE_LOG_LEVEL -> log_level
            - CHECKTRACE_CONSOLE_OUTPUT -> console_output

        Returns:
            CheckTraceConfig instance populated from environment variables

        Raises:
            ValueError: If TRACEHUB_URL is not set
        """
        tracehub_url = os.environ.get("TRACEHUB_URL", "")
        if not tracehub_url:
            raise ValueError("TRACEHUB_URL environment variable is required")

        enabled_str = os.environ.get("CHECKPOINT_TRACING", "true").lower()
        enabled = enabled_str in ("1", "true", "yes", "on")

        console_output_str = os.environ.get("CHECKTRACE_CONSOLE_OUTPUT", "true").lower()
        console_output = console_output_str in ("1", "true", "yes", "on")

        adaptive_str = os.environ.get("CHECKTRACE_ADAPTIVE", "false").lower()
        adaptive_tracing = adaptive_str in ("1", "true", "yes", "on")

        return cls(
            tracehub_url=tracehub_url,
            tracehub_secret=os.environ.get("TRACEHUB_SECRET", ""),
            project_name=os.environ.get("CHECKTRACE_PROJECT", "default"),
            default_source_id=os.environ.get("CHECKTRACE_SOURCE_ID", "XX"),
            enabled=enabled,
            batch_size=int(os.environ.get("CHECKTRACE_BATCH_SIZE", "10")),
            flush_interval=float(os.environ.get("CHECKTRACE_FLUSH_INTERVAL", "1.0")),
            timeout=float(os.environ.get("CHECKTRACE_TIMEOUT", "5.0")),
            retry_count=int(os.environ.get("CHECKTRACE_RETRY_COUNT", "2")),
            log_level=os.environ.get("CHECKTRACE_LOG_LEVEL", "INFO"),
            console_output=console_output,
            adaptive_tracing=adaptive_tracing,
        )


# Global state
_global_config: Optional[CheckTraceConfig] = None
_initialized: bool = False


def init_tracing(config: CheckTraceConfig) -> None:
    """Initialize global tracing configuration.

    This function must be called once at application startup before using
    any tracing functionality. It sets the global configuration that will
    be used by all tracing operations.

    Args:
        config: CheckTraceConfig instance with desired settings

    Raises:
        CheckTraceError: If init_tracing has already been called
    """
    global _global_config, _initialized

    if _initialized:
        raise CheckTraceError(
            "init_tracing() has already been called. "
            "Tracing can only be initialized once per process."
        )

    _global_config = config
    _initialized = True


def get_config() -> CheckTraceConfig:
    """Get the global tracing configuration.

    Returns:
        The global CheckTraceConfig instance

    Raises:
        CheckTraceError: If init_tracing has not been called
    """
    if not _initialized or _global_config is None:
        raise CheckTraceError(
            "Tracing not initialized. Call init_tracing(config) first."
        )

    return _global_config


def is_initialized() -> bool:
    """Check if tracing has been initialized.

    Returns:
        True if init_tracing has been called, False otherwise
    """
    return _initialized


def _reset_for_testing() -> None:
    """Reset global state for testing purposes only.

    WARNING: This function is intended ONLY for use in tests.
    Do not call this in production code.
    """
    global _global_config, _initialized
    _global_config = None
    _initialized = False
