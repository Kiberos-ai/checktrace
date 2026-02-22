"""
Script: decorators.py
Created: 2026-02-10
Purpose: Decorators for automatic checkpoint tracing of function entry/exit
Keywords: decorator, checkpoint, tracing, async, functools
Status: active
Prerequisites:
  - logger.py (get_checkpoint_logger, CheckpointLogger)
Changelog:
  - 2026-02-10: Initial version - @checkpoint decorator for sync/async functions
See-Also: .claude/CLAUDE.md ##Управление скриптами
"""

from __future__ import annotations

import asyncio
import functools
from typing import Any, Callable, Dict, TypeVar

from .logger import get_checkpoint_logger

# Type variable for generic decorator typing
F = TypeVar("F", bound=Callable[..., Any])


# =============================================================================
# Helper Functions
# =============================================================================


def _extract_args_dict(func: Callable, args: tuple, kwargs: dict) -> Dict[str, Any]:
    """Extract function arguments as a dictionary for logging.

    Excludes 'self' and 'cls' parameters from methods.

    Args:
        func: The function being decorated
        args: Positional arguments passed to the function
        kwargs: Keyword arguments passed to the function

    Returns:
        Dictionary with argument names as keys and formatted values
    """
    result = {}

    # Get function code object for argument names
    code = func.__code__
    arg_names = code.co_varnames[: code.co_argcount]

    # Map positional args to their names
    for i, arg in enumerate(args):
        if i < len(arg_names):
            name = arg_names[i]
            # Skip 'self' and 'cls' for methods
            if name not in ("self", "cls"):
                result[name] = _format_value(arg)

    # Add keyword arguments
    for key, value in kwargs.items():
        result[key] = _format_value(value)

    return result


def _format_value(value: Any) -> Any:
    """Format a value for logging, truncating long values.

    Truncation rules:
        - Strings > 100 chars: "{first 100}..."
        - Bytes: "<bytes:{len}>"
        - Lists/tuples > 5 items: "<list:{len} items>" / "<tuple:{len} items>"
        - Dicts > 5 keys: "<dict:{len} keys>"
        - Objects: class name with truncated repr

    Args:
        value: Value to format

    Returns:
        Formatted value suitable for logging
    """
    if isinstance(value, str):
        if len(value) > 100:
            return f"{value[:100]}..."
        return value
    elif isinstance(value, bytes):
        return f"<bytes:{len(value)}>"
    elif isinstance(value, (list, tuple)):
        if len(value) > 5:
            return f"<{type(value).__name__}:{len(value)} items>"
        # Recursively format elements for JSON safety
        return [_format_value(item) for item in value]
    elif isinstance(value, dict):
        if len(value) > 5:
            return f"<dict:{len(value)} keys>"
        # Recursively format values for JSON safety
        return {k: _format_value(v) for k, v in value.items()}
    elif hasattr(value, "__class__") and not isinstance(
        value, (int, float, bool, type(None))
    ):
        # For objects, return class name with repr if short enough
        class_name = value.__class__.__name__
        try:
            repr_str = repr(value)
            if len(repr_str) > 50:
                return f"{class_name}(...)"
            return repr_str
        except Exception:
            return f"{class_name}(...)"
    return value


def _format_result(result: Any) -> Dict[str, Any]:
    """Format function result for logging.

    Args:
        result: The return value from the function

    Returns:
        Dictionary with 'result' key containing formatted value
    """
    if result is None:
        return {"result": None}

    formatted = _format_value(result)
    return {"result": formatted}


def _format_error(exc: Exception) -> Dict[str, Any]:
    """Format exception for logging.

    Args:
        exc: The exception that was raised

    Returns:
        Dictionary with error type and message (message truncated to 200 chars)
    """
    return {"error": exc.__class__.__name__, "message": str(exc)[:200]}


# =============================================================================
# Checkpoint Decorator
# =============================================================================


def checkpoint(layer: str, operation: str) -> Callable[[F], F]:
    """Decorator for automatic checkpoint tracing of function entry/exit.

    Logs function entry with arguments and exit with return value or error.
    Works with both synchronous and asynchronous functions.
    Sensitive data (jwt, token, password, api_key, secret) is automatically
    redacted by the underlying CheckpointLogger.

    Args:
        layer: 2-letter source ID for the checkpoint (e.g., "VB", "WK", "MA")
        operation: Operation name (e.g., "process_document", "spawn_vm")

    Returns:
        Decorated function with checkpoint tracing

    Example:
        @checkpoint("VB", "process_doc")
        async def process_doc(doc_id: str):
            return {"processed": True}

        # Logs:
        # [corr_id] -> FUNC:process_doc {doc_id="123"}
        # [corr_id] <- FUNC:process_doc {result={"processed": True}}

        @checkpoint("WK", "handle_message")
        def handle_message(data: dict):
            return process(data)

        # Also works with sync functions
    """

    def decorator(func: F) -> F:
        logger = get_checkpoint_logger(layer)

        if asyncio.iscoroutinefunction(func):

            @functools.wraps(func)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                # Log entry
                args_dict = _extract_args_dict(func, args, kwargs)
                logger.checkpoint_entry(
                    "FUNC", operation, args_dict if args_dict else None
                )

                try:
                    # Execute function
                    result = await func(*args, **kwargs)

                    # Log successful exit
                    result_dict = _format_result(result)
                    logger.checkpoint_exit("FUNC", operation, result_dict)

                    return result

                except Exception as exc:
                    # Log error exit
                    error_dict = _format_error(exc)
                    logger.checkpoint_exit("FUNC", operation, error_dict)

                    # Re-raise the exception
                    raise

            return async_wrapper  # type: ignore

        else:

            @functools.wraps(func)
            def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
                # Log entry
                args_dict = _extract_args_dict(func, args, kwargs)
                logger.checkpoint_entry(
                    "FUNC", operation, args_dict if args_dict else None
                )

                try:
                    # Execute function
                    result = func(*args, **kwargs)

                    # Log successful exit
                    result_dict = _format_result(result)
                    logger.checkpoint_exit("FUNC", operation, result_dict)

                    return result

                except Exception as exc:
                    # Log error exit
                    error_dict = _format_error(exc)
                    logger.checkpoint_exit("FUNC", operation, error_dict)

                    # Re-raise the exception
                    raise

            return sync_wrapper  # type: ignore

    return decorator


# =============================================================================
# Exports
# =============================================================================

__all__ = [
    "checkpoint",
    "_extract_args_dict",
    "_format_value",
    "_format_result",
    "_format_error",
]


# =============================================================================
# Self-Test
# =============================================================================

if __name__ == "__main__":
    from .config import CheckTraceConfig, _reset_for_testing, init_tracing
    from .context import set_correlation_id

    print("Decorators Self-Test")
    print("=" * 50)

    # Initialize tracing for testing
    _reset_for_testing()
    config = CheckTraceConfig(
        tracehub_url="http://localhost:8099",
        enabled=True,
        console_output=True,
        default_source_id="TS",
    )
    init_tracing(config)
    set_correlation_id("test-decorator-001")

    # Test 1: Sync function
    print("\n1. Sync function with @checkpoint:")

    @checkpoint("MA", "sync_operation")
    def sync_func(name: str, value: int = 42) -> str:
        return f"Hello, {name}! Value: {value}"

    result = sync_func("World", value=100)
    print(f"   Result: {result}")

    # Test 2: Async function
    print("\n2. Async function with @checkpoint:")

    @checkpoint("WS", "async_operation")
    async def async_func(binding_id: str, data: dict) -> dict:
        await asyncio.sleep(0.01)  # Simulate async work
        return {"status": "ok", "binding_id": binding_id}

    result = asyncio.run(async_func("123_456_0", {"action": "spawn"}))
    print(f"   Result: {result}")

    # Test 3: Exception handling
    print("\n3. Exception handling:")

    @checkpoint("WK", "failing_operation")
    def failing_func(x: int) -> int:
        raise ValueError(f"Invalid value: {x}")

    try:
        failing_func(999)
    except ValueError as e:
        print(f"   Caught expected exception: {e}")

    # Test 4: Sensitive data (automatically redacted by logger)
    print("\n4. Function with sensitive params (should be redacted):")

    @checkpoint("JW", "auth_operation")
    def auth_func(user: str, password: str, api_key: str) -> dict:
        return {"token": "secret-jwt-token", "user": user}

    result = auth_func("admin", "supersecret", "sk-1234567890")
    print(f"   Result: {result}")

    # Test 5: Value truncation
    print("\n5. Value truncation:")
    print("   _format_value tests:")
    print(f"   - Long string: {_format_value('x' * 150)}")
    print(f"   - Bytes: {_format_value(b'binary data')}")
    print(f"   - Long list: {_format_value([1, 2, 3, 4, 5, 6, 7, 8])}")
    print(f"   - Long dict: {_format_value({f'k{i}': i for i in range(10)})}")

    # Test 6: Methods (self excluded)
    print("\n6. Method with self param:")

    class TestClass:
        @checkpoint("CL", "method_call")
        def method(self, x: int) -> int:
            return x * 2

    obj = TestClass()
    result = obj.method(21)
    print(f"   Result: {result}")

    print("\n" + "=" * 50)
    print("Decorators Self-Test Complete")
