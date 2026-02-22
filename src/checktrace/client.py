"""
Script: client.py
Created: 2026-02-10
Purpose: TraceHub client for CheckTrace SDK - background thread sender and query client
Keywords: tracing, client, sdk, http, async, queue
Status: active
Prerequisites:
  - httpx (HTTP client)
  - config.py (CheckTraceConfig)
Changelog:
  - 2026-02-10: Initial version - TraceEntry, TraceHubClient, TraceHubQueryClient
See-Also: .claude/CLAUDE.md ##Управление скриптами
"""

from __future__ import annotations

import atexit
import json
import socket
import threading
import time
from dataclasses import dataclass, field
from queue import Empty, Queue
from typing import Any, Callable, Dict, List, Optional

try:
    import httpx

    HTTPX_AVAILABLE = True
except ImportError:
    HTTPX_AVAILABLE = False

from .config import CheckTraceConfig, get_config, is_initialized

_HOSTNAME = socket.gethostname()


# =============================================================================
# Trace Entry
# =============================================================================


@dataclass
class TraceEntry:
    """Single trace entry to send to TraceHub.

    Attributes:
        source_id: 2-letter source identifier (e.g., "BK", "WK")
        correlation_id: Full correlation ID for request tracing
        timestamp: Unix timestamp in milliseconds
        suffix: 3-char suffix from correlation ID
        direction: Arrow direction "->" (outgoing) or "<-" (incoming)
        operation: Operation name (e.g., "POST", "GET", "CALL")
        endpoint: Target endpoint or function name
        data: Optional structured data payload
        hostname: Machine hostname (auto-populated)
        raw_line: Original log line if parsed from logs
    """

    source_id: str
    correlation_id: str
    timestamp: float  # Unix ms
    suffix: str
    direction: str  # "->" or "<-"
    operation: str
    endpoint: str
    data: Optional[Dict[str, Any]] = None
    hostname: str = field(default_factory=lambda: _HOSTNAME)
    raw_line: Optional[str] = None
    project_name: str = ""

    def to_dict(self) -> Dict[str, Any]:
        """Convert trace entry to dictionary for JSON serialization."""
        return {
            "source_id": self.source_id,
            "correlation_id": self.correlation_id,
            "timestamp": self.timestamp,
            "suffix": self.suffix,
            "direction": self.direction,
            "operation": self.operation,
            "endpoint": self.endpoint,
            "data": self.data,
            "hostname": self.hostname,
            "raw_line": self.raw_line,
            "project_name": self.project_name,
        }


# =============================================================================
# TraceHub Client (Background Sender)
# =============================================================================


class AdaptiveTracingManager:
    """Background manager that polls TracHub /tracing/config for adaptive sampling.

    Implements CR-04, CR-05: SDK config polling with ETag + jitter, should_trace() gate.
    Implements CN-02: Background daemon thread, does not block main thread.
    Implements CN-04: Fails to COLD (rate=0.0) when TracHub unreachable.
    """

    def __init__(self, base_url: str, secret: str = "", timeout: float = 5.0):
        self.base_url = base_url.rstrip("/")
        self.secret = secret
        self.timeout = timeout

        self._hot_correlations: Dict[str, float] = {}  # corr_id -> rate
        self._default_rate: float = 0.0  # COLD rate (fail-safe)
        self._warm_rate: float = 0.1
        self._last_etag: str = ""
        self._running = True
        self._lock = threading.Lock()

        self._thread = threading.Thread(target=self._poll_loop, daemon=True)
        self._thread.start()

    def _poll_loop(self):
        """Poll /tracing/config with jitter 25-35s."""
        import random

        while self._running:
            try:
                self._fetch_config()
            except Exception as e:
                # CN-04: Fail to COLD on any error
                with self._lock:
                    self._hot_correlations = {}
                    self._default_rate = 0.0
                print(f"[CheckTrace] Adaptive config poll failed: {e}")

            # Jitter: 25-35 seconds (DB-02)
            sleep_time = 25 + random.random() * 10
            # Sleep in small increments to allow quick shutdown
            deadline = time.time() + sleep_time
            while self._running and time.time() < deadline:
                time.sleep(0.5)

    def _fetch_config(self):
        """Fetch /tracing/config with ETag support."""
        if not HTTPX_AVAILABLE:
            return

        headers: Dict[str, str] = {}
        if self.secret:
            headers["X-TraceHub-Secret"] = self.secret
        if self._last_etag:
            headers["If-None-Match"] = f'"{self._last_etag}"'

        with httpx.Client(timeout=self.timeout) as client:
            response = client.get(
                f"{self.base_url}/tracing/config",
                headers=headers,
            )

            if response.status_code == 304:
                return  # Config unchanged

            if response.status_code != 200:
                return

            data = response.json()

            with self._lock:
                self._default_rate = data.get("default_rate", 0.0)
                self._warm_rate = data.get("warm_rate", 0.1)
                hot = data.get("hot_correlations", {})
                self._hot_correlations = {
                    cid: info.get("rate", 1.0) for cid, info in hot.items()
                }

                etag = data.get("etag")
                if etag:
                    self._last_etag = str(etag)

    def should_trace(self, corr_id: str) -> bool:
        """Fast local check: should this correlation be traced?

        O(1) dict lookup. Thread-safe via lock.
        Returns True for HOT correlations (100%).
        Returns random sample for WARM/COLD based on rates.
        """
        import random

        with self._lock:
            if corr_id in self._hot_correlations:
                return True
            return random.random() < self._default_rate

    def close(self):
        """Stop the polling thread."""
        self._running = False
        if self._thread:
            self._thread.join(timeout=2.0)


class TraceHubClient:
    """Background thread client for sending traces to TraceHub.

    Uses a thread-safe queue and background daemon thread for non-blocking sends.
    Batches traces and flushes periodically or when batch is full.

    Critical Requirements:
        - CR-05: Background thread + queue for non-blocking trace sending
        - CR-06: Graceful degradation when TraceHub unavailable
        - CN-02: Must NOT block main thread on trace sending
        - CN-03: Must NOT crash when TraceHub is down

    Usage:
        config = CheckTraceConfig(tracehub_url="http://tracehub:8099")
        client = TraceHubClient(config)
        client.send(TraceEntry(...))
        # Traces are batched and sent asynchronously

        # On shutdown (automatic via atexit)
        client.flush()
        client.close()
    """

    def __init__(self, config: CheckTraceConfig):
        """Initialize TraceHub client from config object.

        Args:
            config: CheckTraceConfig instance (NOT from env, uses config object)
        """
        self.base_url = config.tracehub_url.rstrip("/")
        self.secret = config.tracehub_secret
        self.batch_size = config.batch_size
        self.flush_interval = config.flush_interval
        self.timeout = config.timeout
        self.retry_count = config.retry_count
        self.enabled = config.enabled
        self.project_name = config.project_name

        self._adaptive: Optional[AdaptiveTracingManager] = None
        if config.adaptive_tracing and HTTPX_AVAILABLE and self.base_url and self.enabled:
            self._adaptive = AdaptiveTracingManager(self.base_url, self.secret, self.timeout)

        self._queue: Queue[TraceEntry] = Queue()
        self._running = True
        self._thread: Optional[threading.Thread] = None
        self._shutdown_registered = False

        if HTTPX_AVAILABLE and self.base_url and self.enabled:
            self._start_sender()

    def _start_sender(self) -> None:
        """Start background sender thread."""
        self._thread = threading.Thread(target=self._sender_loop, daemon=True)
        self._thread.start()
        if not self._shutdown_registered:
            atexit.register(self._shutdown)
            self._shutdown_registered = True

    def _sender_loop(self) -> None:
        """Background loop that batches and sends traces.

        Runs until _running is False and queue is empty.
        """
        batch: List[TraceEntry] = []
        last_flush = time.time()

        while self._running or not self._queue.empty():
            try:
                try:
                    entry = self._queue.get(timeout=0.1)
                    batch.append(entry)
                except Empty:
                    pass

                now = time.time()
                should_flush = len(batch) >= self.batch_size or (
                    batch and now - last_flush >= self.flush_interval
                )

                if should_flush and batch:
                    self._send_batch(batch)
                    batch = []
                    last_flush = now

            except Exception as e:
                print(f"[CheckTrace] Sender error: {e}")

        if batch:
            self._send_batch(batch)

    def _send_batch(self, batch: List[TraceEntry]) -> None:
        """Send batch of traces to TraceHub.

        Implements CR-06 and CN-03: NEVER raises exceptions.
        All errors are caught, logged, and swallowed.

        Args:
            batch: List of TraceEntry objects to send
        """
        if not batch:
            return

        if not HTTPX_AVAILABLE:
            print("[CheckTrace] httpx not available, traces not sent")
            return

        for entry in batch:
            if not entry.project_name:
                entry.project_name = self.project_name

        payload = {"traces": [t.to_dict() for t in batch]}
        headers = {}
        if self.secret:
            headers["X-TraceHub-Secret"] = self.secret

        for attempt in range(self.retry_count + 1):
            try:
                with httpx.Client(timeout=self.timeout) as client:
                    response = client.post(
                        f"{self.base_url}/ingest",
                        json=payload,
                        headers=headers,
                    )
                    if response.status_code == 200:
                        return
                    elif response.status_code in (401, 403):
                        print(
                            f"[CheckTrace] Auth failed: {response.status_code} - "
                            "check TRACEHUB_SECRET"
                        )
                        return
                    else:
                        print(f"[CheckTrace] Ingest failed: {response.status_code}")
            except httpx.ConnectError:
                if attempt == self.retry_count:
                    print("[CheckTrace] TraceHub unavailable, traces dropped")
                else:
                    time.sleep(0.1 * (attempt + 1))
            except httpx.TimeoutException:
                if attempt == self.retry_count:
                    print("[CheckTrace] TraceHub timeout, traces dropped")
                else:
                    time.sleep(0.1 * (attempt + 1))
            except Exception as e:
                if attempt == self.retry_count:
                    print(f"[CheckTrace] Failed after {self.retry_count + 1} attempts: {e}")
                else:
                    time.sleep(0.1 * (attempt + 1))

    def send(self, entry: TraceEntry) -> None:
        """Queue trace entry for sending (non-blocking).

        Implements CN-02: Must NOT block main thread.

        Args:
            entry: TraceEntry to queue for sending
        """
        # CR-04: Skip trace if adaptive manager says no
        if self._adaptive and not self._adaptive.should_trace(entry.correlation_id):
            return
        if self._running and self.base_url and self.enabled:
            self._queue.put(entry)

    def flush(self) -> None:
        """Flush pending traces (blocking wait for queue drain)."""
        if not self._thread:
            return

        deadline = time.time() + 5.0
        while not self._queue.empty() and time.time() < deadline:
            time.sleep(0.1)

    def close(self) -> None:
        """Stop the sender thread."""
        if self._adaptive:
            self._adaptive.close()
        self._running = False
        if self._thread:
            self._thread.join(timeout=2.0)

    def _shutdown(self) -> None:
        """Called at process exit via atexit."""
        self.flush()
        self.close()


# =============================================================================
# TraceHub Query Client (for CLI)
# =============================================================================


class TraceHubQueryClient:
    """Synchronous client for querying traces from TraceHub.

    Used by CLI to retrieve and display traces. Unlike TraceHubClient,
    this client is for reading data, not sending.

    Usage:
        client = TraceHubQueryClient("http://tracehub:8099")
        traces = client.get_traces("correlation-id-123")
    """

    def __init__(
        self,
        base_url: str,
        secret: str = "",
        timeout: float = 10.0,
    ):
        """Initialize query client.

        Args:
            base_url: TraceHub server URL
            secret: Optional authentication secret
            timeout: Request timeout in seconds
        """
        self.base_url = base_url.rstrip("/")
        self.secret = secret
        self.timeout = timeout

    def _get_headers(self) -> Dict[str, str]:
        """Get request headers including auth if configured."""
        headers = {}
        if self.secret:
            headers["X-TraceHub-Secret"] = self.secret
        return headers

    def get_traces(
        self,
        correlation_id: str,
        source_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Get traces for a correlation ID.

        Args:
            correlation_id: Correlation ID to query
            source_id: Optional source filter

        Returns:
            Dict with trace data from TraceHub

        Raises:
            httpx.HTTPError: On request failure
        """
        if not HTTPX_AVAILABLE:
            raise RuntimeError("httpx is required for TraceHubQueryClient")

        params: Dict[str, Any] = {}
        if source_id:
            params["source"] = source_id

        with httpx.Client(timeout=self.timeout) as client:
            response = client.get(
                f"{self.base_url}/traces/{correlation_id}",
                params=params,
                headers=self._get_headers(),
            )
            response.raise_for_status()
            return response.json()

    def list_correlations(self, limit: int = 50) -> Dict[str, Any]:
        """List recent correlation IDs.

        Args:
            limit: Maximum number of correlations to return

        Returns:
            Dict with correlation list from TraceHub

        Raises:
            httpx.HTTPError: On request failure
        """
        if not HTTPX_AVAILABLE:
            raise RuntimeError("httpx is required for TraceHubQueryClient")

        with httpx.Client(timeout=self.timeout) as client:
            response = client.get(
                f"{self.base_url}/correlations",
                params={"limit": limit},
                headers=self._get_headers(),
            )
            response.raise_for_status()
            return response.json()

    def stream_traces(
        self,
        correlation_id: str,
        callback: Callable[[Dict[str, Any]], None],
        timeout: int = 60,
    ) -> None:
        """Stream traces in real-time via SSE.

        Args:
            correlation_id: Correlation ID to stream
            callback: Function called with each trace dict
            timeout: Stream timeout in seconds
        """
        if not HTTPX_AVAILABLE:
            raise RuntimeError("httpx is required for TraceHubQueryClient")

        with httpx.Client(timeout=None) as client:
            with client.stream(
                "GET",
                f"{self.base_url}/traces/{correlation_id}/stream",
                params={"timeout": timeout},
                headers=self._get_headers(),
            ) as response:
                for line in response.iter_lines():
                    if line.startswith("data: "):
                        data = json.loads(line[6:])
                        if data.get("type") == "timeout":
                            break
                        callback(data)


# =============================================================================
# Global Client Management
# =============================================================================

_client: Optional[TraceHubClient] = None


def get_client() -> Optional[TraceHubClient]:
    """Get or create global TraceHub client.

    Lazy initialization: creates client from global config on first call.

    Returns:
        TraceHubClient instance if configured, None otherwise
    """
    global _client

    if _client is None and is_initialized() and HTTPX_AVAILABLE:
        config = get_config()
        if config.enabled and config.tracehub_url:
            _client = TraceHubClient(config)

    return _client


def send_trace(entry: TraceEntry) -> None:
    """Send trace via global client (if configured).

    Convenience function for sending traces without managing client lifecycle.

    Args:
        entry: TraceEntry to send
    """
    client = get_client()
    if client:
        client.send(entry)


def is_tracehub_enabled() -> bool:
    """Check if TraceHub is configured and available.

    Returns:
        True if tracing is initialized, enabled, and httpx is available
    """
    if not is_initialized() or not HTTPX_AVAILABLE:
        return False
    try:
        config = get_config()
        return bool(config.enabled and config.tracehub_url)
    except Exception:
        return False


def should_trace(corr_id: str) -> bool:
    """Check if correlation should be traced (adaptive tracing gate).

    Returns True if:
    - Adaptive tracing is not enabled (trace everything)
    - Correlation is HOT
    - Random sample passes for COLD/WARM rate

    Returns False if adaptive is enabled and correlation should be skipped.
    """
    client = get_client()
    if client is None or client._adaptive is None:
        return True  # No adaptive = trace everything (CN-03)
    return client._adaptive.should_trace(corr_id)


def _reset_client_for_testing() -> None:
    """Reset global client for testing purposes only.

    WARNING: This function is intended ONLY for use in tests.
    Do not call this in production code.
    """
    global _client
    if _client is not None:
        _client.close()
        _client = None


# =============================================================================
# Convenience Functions
# =============================================================================


def create_trace_entry(
    source_id: str,
    correlation_id: str,
    timestamp_ms: float,
    suffix: str,
    direction: str,
    operation: str,
    endpoint: str,
    data: Optional[Dict[str, Any]] = None,
    raw_line: Optional[str] = None,
    project_name: str = "",
) -> TraceEntry:
    """Create trace entry with defaults.

    Args:
        source_id: 2-letter source identifier
        correlation_id: Full correlation ID
        timestamp_ms: Unix timestamp in milliseconds
        suffix: 3-char suffix from correlation ID
        direction: "->" or "<-"
        operation: Operation name
        endpoint: Target endpoint
        data: Optional structured data
        raw_line: Optional original log line

    Returns:
        TraceEntry instance
    """
    return TraceEntry(
        source_id=source_id,
        correlation_id=correlation_id,
        timestamp=timestamp_ms,
        suffix=suffix,
        direction=direction,
        operation=operation,
        endpoint=endpoint,
        data=data,
        hostname=_HOSTNAME,
        raw_line=raw_line,
        project_name=project_name,
    )


# =============================================================================
# Testing
# =============================================================================

if __name__ == "__main__":
    print("CheckTrace Client Test")
    print(f"HTTPX available: {HTTPX_AVAILABLE}")
    print(f"Initialized: {is_initialized()}")
    print(f"TraceHub enabled: {is_tracehub_enabled()}")

    if not is_initialized():
        print("\nTo test, initialize tracing first:")
        print("  from checktrace import init_tracing, CheckTraceConfig")
        print('  init_tracing(CheckTraceConfig(tracehub_url="http://localhost:8099"))')
