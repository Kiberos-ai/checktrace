"""
Script: cli.py
Created: 2026-02-10
Purpose: CLI for querying traces from TraceHub
Keywords: cli, typer, traces, query, streaming, subscribe, inbox
Status: active
Prerequisites:
  - typer (CLI framework)
  - client.py (TraceHubQueryClient)
  - subscriptions.py (SubscriptionRegistry)
  - session_detect.py (detect_session_id)
Changelog:
  - 2026-02-10: Initial version - list, get, stream commands
  - 2026-02-21: Added subscribe, unsubscribe, subscriptions, inbox commands (Task 3)
See-Also: .claude/CLAUDE.md ##Управление скриптами
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from typing import Any

import typer

try:
    import httpx

    HTTPX_AVAILABLE = True
except ImportError:
    HTTPX_AVAILABLE = False

from .client import TraceHubQueryClient

app = typer.Typer(
    name="checktrace",
    help="CLI for querying traces from TraceHub",
    no_args_is_help=True,
)


def _get_client(url: str | None, secret: str | None) -> TraceHubQueryClient:
    """Create TraceHubQueryClient with URL and secret.

    Resolves URL and secret from CLI options or environment variables.

    Args:
        url: TraceHub URL from CLI option
        secret: TraceHub secret from CLI option

    Returns:
        Configured TraceHubQueryClient

    Raises:
        typer.Exit: If URL is not provided
    """
    if not HTTPX_AVAILABLE:
        typer.secho("Error: httpx is required. Install with: pip install httpx", fg="red")
        raise typer.Exit(1)

    resolved_url = url or os.environ.get("TRACEHUB_URL", "")
    resolved_secret = secret or os.environ.get("TRACEHUB_SECRET", "")

    if not resolved_url:
        typer.secho(
            "Error: TraceHub URL required. Use --url or set TRACEHUB_URL environment variable.",
            fg="red",
        )
        raise typer.Exit(1)

    return TraceHubQueryClient(
        base_url=resolved_url,
        secret=resolved_secret,
    )


def _format_timestamp(ts: float) -> str:
    """Format Unix timestamp (ms) to human-readable string."""
    try:
        dt = datetime.fromtimestamp(ts / 1000.0)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    except (ValueError, OSError):
        return str(ts)


def _truncate(text: str, max_len: int = 50) -> str:
    """Truncate string to max length with ellipsis."""
    if len(text) <= max_len:
        return text
    return text[: max_len - 3] + "..."


def _print_correlations_table(data: dict[str, Any]) -> None:
    """Print correlations in table format."""
    correlations = data.get("correlations", [])
    if not correlations:
        typer.secho("No correlations found.", fg="yellow")
        return

    typer.secho(
        f"{'CORRELATION_ID':<40} {'TRACES':>7} {'DURATION':>10} {'SOURCES':<20}",
        fg="bright_white",
        bold=True,
    )
    typer.secho("-" * 80, fg="bright_black")

    for corr in correlations:
        corr_id = corr.get("correlation_id", "")[:40]
        trace_count = corr.get("trace_count", 0)
        duration_ms = corr.get("duration_ms", 0)
        sources = ", ".join(corr.get("sources", []))
        sources = _truncate(sources, 20)

        typer.echo(f"{corr_id:<40} {trace_count:>7} {duration_ms:>8}ms {sources:<20}")


def _print_correlations_json(data: dict[str, Any]) -> None:
    """Print correlations as JSON."""
    typer.echo(json.dumps(data, indent=2))


def _print_traces_table(data: dict[str, Any]) -> None:
    """Print traces in table format."""
    traces = data.get("traces", [])
    if not traces:
        typer.secho("No traces found.", fg="yellow")
        return

    typer.secho(
        f"{'TIMESTAMP':<24} {'SRC':>4} {'DIR':>3} {'OPERATION':<8} {'ENDPOINT':<35}",
        fg="bright_white",
        bold=True,
    )
    typer.secho("-" * 80, fg="bright_black")

    for trace in traces:
        ts = _format_timestamp(trace.get("timestamp", 0))
        src = trace.get("source_id", "")[:4]
        direction = trace.get("direction", "")
        operation = trace.get("operation", "")[:8]
        endpoint = _truncate(trace.get("endpoint", ""), 35)

        color = "green" if direction == "->" else "cyan"
        typer.secho(
            f"{ts:<24} {src:>4} {direction:>3} {operation:<8} {endpoint:<35}",
            fg=color,
        )


def _print_traces_json(data: dict[str, Any]) -> None:
    """Print traces as JSON."""
    typer.echo(json.dumps(data, indent=2))


def _print_traces_raw(data: dict[str, Any]) -> None:
    """Print traces in raw format (one per line)."""
    traces = data.get("traces", [])
    for trace in traces:
        raw_line = trace.get("raw_line")
        if raw_line:
            typer.echo(raw_line)
        else:
            _format_timestamp(trace.get("timestamp", 0))
            src = trace.get("source_id", "")
            suffix = trace.get("suffix", "")
            corr_id = trace.get("correlation_id", "")
            direction = trace.get("direction", "")
            operation = trace.get("operation", "")
            endpoint = trace.get("endpoint", "")
            typer.echo(f"[{src}:{suffix}] [{corr_id}] {direction} {operation}:{endpoint}")


def _print_stream_trace(trace: dict[str, Any]) -> None:
    """Print a single trace from stream."""
    ts = _format_timestamp(trace.get("timestamp", 0))
    src = trace.get("source_id", "")
    suffix = trace.get("suffix", "")
    direction = trace.get("direction", "")
    operation = trace.get("operation", "")
    endpoint = trace.get("endpoint", "")

    color = "green" if direction == "->" else "cyan"
    typer.secho(
        f"[{ts}] [{src}:{suffix}] {direction} {operation}:{endpoint}",
        fg=color,
    )


@app.command("list")
def list_correlations(
    limit: int = typer.Option(50, "--limit", "-l", help="Maximum number of correlations"),
    format: str = typer.Option("table", "--format", "-f", help="Output format: table or json"),
    url: str | None = typer.Option(
        None,
        "--url",
        "-u",
        envvar="TRACEHUB_URL",
        help="TraceHub URL (default: TRACEHUB_URL env)",
    ),
    secret: str | None = typer.Option(
        None,
        "--secret",
        "-s",
        envvar="TRACEHUB_SECRET",
        help="TraceHub secret (default: TRACEHUB_SECRET env)",
    ),
) -> None:
    """List recent correlation IDs with summary.

    Shows correlation IDs, trace counts, durations, and sources.
    """
    client = _get_client(url, secret)

    try:
        data = client.list_correlations(limit=limit)

        if format == "json":
            _print_correlations_json(data)
        else:
            _print_correlations_table(data)

    except httpx.ConnectError:
        typer.secho(f"Error: Cannot connect to TraceHub at {client.base_url}", fg="red")
        raise typer.Exit(1)
    except httpx.TimeoutException:
        typer.secho("Error: Request to TraceHub timed out", fg="red")
        raise typer.Exit(1)
    except httpx.HTTPStatusError as e:
        typer.secho(f"Error: TraceHub returned {e.response.status_code}", fg="red")
        raise typer.Exit(1)
    except Exception as e:
        typer.secho(f"Error: {e}", fg="red")
        raise typer.Exit(1)


@app.command("get")
def get_traces(
    correlation_id: str = typer.Argument(..., help="Correlation ID to query"),
    source: str | None = typer.Option(
        None, "--source", "-S", help="Filter by source ID (e.g., BK, WK)"
    ),
    format: str = typer.Option(
        "table", "--format", "-f", help="Output format: table, json, or raw"
    ),
    url: str | None = typer.Option(
        None,
        "--url",
        "-u",
        envvar="TRACEHUB_URL",
        help="TraceHub URL (default: TRACEHUB_URL env)",
    ),
    secret: str | None = typer.Option(
        None,
        "--secret",
        "-s",
        envvar="TRACEHUB_SECRET",
        help="TraceHub secret (default: TRACEHUB_SECRET env)",
    ),
) -> None:
    """Get all traces for a correlation ID.

    Shows timestamp, source, direction, operation, and endpoint for each trace.
    """
    client = _get_client(url, secret)

    try:
        data = client.get_traces(correlation_id=correlation_id, source_id=source)

        # Display adaptive hint if present
        hint = data.get("adaptive_hint")
        if hint and format != "json":  # JSON format includes it naturally
            prev = hint.get("previous_state", "cold")
            retry = hint.get("retry_after_seconds", 45)
            typer.secho(
                f"\n⚠ Tracing was {prev.upper()} for this correlation. Full recording activated.",
                fg="yellow", bold=True,
            )
            typer.secho(
                f"  Check back in ~{retry}s for complete trace data.\n",
                fg="yellow",
            )

        if format == "json":
            _print_traces_json(data)
        elif format == "raw":
            _print_traces_raw(data)
        else:
            _print_traces_table(data)

    except httpx.ConnectError:
        typer.secho(f"Error: Cannot connect to TraceHub at {client.base_url}", fg="red")
        raise typer.Exit(1)
    except httpx.TimeoutException:
        typer.secho("Error: Request to TraceHub timed out", fg="red")
        raise typer.Exit(1)
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            typer.secho(f"Error: Correlation ID '{correlation_id}' not found", fg="yellow")
        else:
            typer.secho(f"Error: TraceHub returned {e.response.status_code}", fg="red")
        raise typer.Exit(1)
    except Exception as e:
        typer.secho(f"Error: {e}", fg="red")
        raise typer.Exit(1)


@app.command("stream")
def stream_traces(
    correlation_id: str = typer.Argument(..., help="Correlation ID to stream"),
    timeout: int = typer.Option(60, "--timeout", "-t", help="Stream timeout in seconds"),
    url: str | None = typer.Option(
        None,
        "--url",
        "-u",
        envvar="TRACEHUB_URL",
        help="TraceHub URL (default: TRACEHUB_URL env)",
    ),
    secret: str | None = typer.Option(
        None,
        "--secret",
        "-s",
        envvar="TRACEHUB_SECRET",
        help="TraceHub secret (default: TRACEHUB_SECRET env)",
    ),
) -> None:
    """Stream traces in real-time for a correlation ID.

    Prints each trace as it arrives via SSE.
    Press Ctrl+C to stop streaming.
    """
    client = _get_client(url, secret)

    typer.secho(f"Streaming traces for {correlation_id} (timeout: {timeout}s)...", fg="bright_blue")
    typer.secho("Press Ctrl+C to stop.\n", fg="bright_black")

    try:
        client.stream_traces(
            correlation_id=correlation_id,
            callback=_print_stream_trace,
            timeout=timeout,
        )
        typer.secho("\nStream ended.", fg="bright_black")

    except KeyboardInterrupt:
        typer.secho("\nStream stopped by user.", fg="yellow")
        raise typer.Exit(0)
    except httpx.ConnectError:
        typer.secho(f"Error: Cannot connect to TraceHub at {client.base_url}", fg="red")
        raise typer.Exit(1)
    except httpx.TimeoutException:
        typer.secho("Error: Stream timed out", fg="red")
        raise typer.Exit(1)
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            typer.secho(f"Error: Correlation ID '{correlation_id}' not found", fg="yellow")
        else:
            typer.secho(f"Error: TraceHub returned {e.response.status_code}", fg="red")
        raise typer.Exit(1)
    except Exception as e:
        typer.secho(f"Error: {e}", fg="red")
        raise typer.Exit(1)


def _detect_session() -> str | None:
    """Auto-detect session_id. Show warning if not found."""
    from .session_detect import detect_session_id

    sid = detect_session_id()
    if not sid:
        typer.secho("Warning: Could not detect session ID", fg="yellow")
    return sid


def _detect_project() -> str:
    """Detect project name from env or cwd."""
    return os.environ.get("CHECKTRACE_PROJECT", "") or os.path.basename(os.getcwd())


def _get_registry():
    """Get registry instance with auto-resolved path."""
    from .subscriptions import SubscriptionRegistry

    return SubscriptionRegistry()


def _format_age(created_at: str) -> str:
    """Format ISO timestamp as human age (e.g., '2h15m')."""
    try:
        created = datetime.fromisoformat(created_at)
        now = datetime.now(created.tzinfo)
        delta = now - created
        total_sec = int(delta.total_seconds())
        if total_sec < 60:
            return f"{total_sec}s"
        if total_sec < 3600:
            return f"{total_sec // 60}m"
        hours = total_sec // 3600
        mins = (total_sec % 3600) // 60
        if hours < 24:
            return f"{hours}h{mins}m"
        days = hours // 24
        return f"{days}d{hours % 24}h"
    except (ValueError, TypeError):
        return "?"


@app.command("subscribe")
def subscribe_cmd(
    correlation_id: str = typer.Argument(..., help="Correlation ID to subscribe to"),
    alias: str | None = typer.Option(None, "--alias", "-a", help="Human-readable name"),
    source: list[str] | None = typer.Option(None, "--source", "-S", help="Source ID filter (repeatable)"),
    tag: list[str] | None = typer.Option(None, "--tag", "-T", help="Tag filter (repeatable)"),
    severity: str | None = typer.Option(None, "--severity", help="Minimum severity (info/warn/error)"),
    url: str | None = typer.Option(
        None, "--url", "-u", envvar="TRACEHUB_URL", help="TraceHub URL (default: TRACEHUB_URL env)",
    ),
    secret: str | None = typer.Option(
        None, "--secret", "-s", envvar="TRACEHUB_SECRET", help="TraceHub secret (default: TRACEHUB_SECRET env)",
    ),
) -> None:
    """Subscribe to a correlation ID for inbox monitoring."""
    session_id = _detect_session()
    project = _detect_project()
    registry = _get_registry()

    resolved_url = url or os.environ.get("TRACEHUB_URL", "")
    resolved_secret = secret or os.environ.get("TRACEHUB_SECRET", "")

    entry = registry.subscribe(
        correlation_id=correlation_id,
        alias=alias,
        session_id=session_id,
        project_path=os.getcwd(),
        project_slug=project,
        cwd=os.getcwd(),
        tracehub_url=resolved_url,
        tracehub_secret=resolved_secret,
        source_ids=source or [],
        tags=tag or [],
        severity_min=severity,
    )

    sub_id = entry["sub_id"]
    display_alias = f"'{alias}' " if alias else ""
    sources_str = ",".join(source) if source else "all"
    session_short = session_id[:8] if session_id else "none"

    typer.secho(
        f"Subscribed [{sub_id}] {display_alias}→ {correlation_id} "
        f"(sources={sources_str}, session={session_short})",
        fg="green",
    )


@app.command("unsubscribe")
def unsubscribe_cmd(
    correlation_id: str | None = typer.Argument(None, help="Correlation ID to unsubscribe from"),
    alias: str | None = typer.Option(None, "--alias", "-a", help="Unsubscribe by alias"),
    all_subs: bool = typer.Option(False, "--all", help="Deactivate all for caller's session/project"),
    force_global: bool = typer.Option(False, "--force-global", help="Deactivate ALL across all sessions (admin)"),
) -> None:
    """Unsubscribe from a correlation ID."""
    session_id = _detect_session()
    registry = _get_registry()

    if force_global:
        deactivated = registry.unsubscribe(
            correlation_id=correlation_id,
            alias=alias,
            force_global=True,
        )
    elif all_subs:
        deactivated = registry.unsubscribe(
            session_id=session_id,
            project_path=os.getcwd(),
        )
    elif correlation_id:
        deactivated = registry.unsubscribe(
            correlation_id=correlation_id,
            session_id=session_id,
        )
    elif alias:
        deactivated = registry.unsubscribe(
            alias=alias,
            session_id=session_id,
        )
    else:
        typer.secho("Error: Provide correlation_id, --alias, --all, or --force-global", fg="red")
        raise typer.Exit(1)

    if not deactivated:
        typer.secho("No active subscriptions matched.", fg="yellow")
        return

    for sub_id in deactivated:
        typer.secho(f"Unsubscribed [{sub_id}]", fg="green")


@app.command("subscriptions")
def subscriptions_cmd(
    stale: bool = typer.Option(False, "--stale", help="Show only stale subscriptions"),
    format: str = typer.Option("table", "--format", "-f", help="Output format: table or json"),
) -> None:
    """List active subscriptions."""
    registry = _get_registry()

    if stale:
        stale_items = registry.detect_stale()
        subs = [item["subscription"] for item in stale_items]
        stale_reasons = {item["subscription"]["sub_id"]: item["reason"] for item in stale_items}
    else:
        subs = registry.get_all_active()
        stale_reasons = {}

    if format == "json":
        typer.echo(json.dumps(subs, indent=2))
        return

    if not subs:
        typer.secho("No active subscriptions.", fg="yellow")
        return

    typer.secho(
        f"{'SUB_ID':<12} {'ALIAS':<12} {'CORR_ID':<20} {'SESSION':<10} {'PROJECT':<12} {'AGE':<8} {'STATUS':<10}",
        fg="bright_white",
        bold=True,
    )
    typer.secho("-" * 86, fg="bright_black")

    for s in subs:
        sub_id = s.get("sub_id", "")[:12]
        sub_alias = _truncate(s.get("alias") or "-", 12)
        corr_id = _truncate(s.get("correlation_id", ""), 20)
        sf = s.get("subscribed_from", {})
        session = (sf.get("session_id") or "")[:8]
        project = _truncate(sf.get("project_slug") or "-", 12)
        age = _format_age(s.get("created_at", ""))
        status = stale_reasons.get(s.get("sub_id", ""), "active")

        color = "yellow" if status != "active" else None
        typer.secho(
            f"{sub_id:<12} {sub_alias:<12} {corr_id:<20} {session:<10} {project:<12} {age:<8} {status:<10}",
            fg=color,
        )


@app.command("inbox")
def inbox_cmd(
    correlation_id: str | None = typer.Argument(None, help="Filter by correlation ID"),
    expand: bool = typer.Option(False, "--expand", help="Show individual traces"),
    clear: bool = typer.Option(False, "--clear", help="Advance cursor, mark all read"),
    format: str = typer.Option("table", "--format", "-f", help="Output format: table or json"),
    url: str | None = typer.Option(
        None, "--url", "-u", envvar="TRACEHUB_URL", help="TraceHub URL (default: TRACEHUB_URL env)",
    ),
    secret: str | None = typer.Option(
        None, "--secret", "-s", envvar="TRACEHUB_SECRET", help="TraceHub secret (default: TRACEHUB_SECRET env)",
    ),
) -> None:
    """Check inbox for new traces across subscriptions."""
    if not HTTPX_AVAILABLE:
        typer.secho("Error: httpx is required. Install with: pip install httpx", fg="red")
        raise typer.Exit(1)

    session_id = _detect_session()
    if not session_id:
        typer.secho("Error: Cannot detect session ID. Inbox requires session context.", fg="red")
        raise typer.Exit(1)

    registry = _get_registry()
    subs = registry.get_active_for_session(session_id)

    if correlation_id:
        subs = [s for s in subs if s.get("correlation_id") == correlation_id]

    if not subs:
        typer.secho("No active subscriptions for this session.", fg="yellow")
        return

    all_results: list[dict[str, Any]] = []

    for sub in subs:
        sub_url = sub.get("tracehub_url") or url or os.environ.get("TRACEHUB_URL", "")
        sub_secret = sub.get("tracehub_secret") or secret or os.environ.get("TRACEHUB_SECRET", "")

        if not sub_url:
            continue

        client = TraceHubQueryClient(base_url=sub_url, secret=sub_secret)
        cursor_ts = sub.get("cursor", {}).get("last_ts", 0)

        try:
            data = client.get_traces(correlation_id=sub["correlation_id"])
            traces = data.get("traces", [])

            new_traces = [t for t in traces if (t.get("timestamp") or 0) > cursor_ts]

            if not new_traces:
                continue

            from .subscriptions import SubscriptionRegistry

            burst = SubscriptionRegistry.group_traces_for_burst(new_traces)
            all_results.append({
                "sub_id": sub["sub_id"],
                "alias": sub.get("alias"),
                "correlation_id": sub["correlation_id"],
                "new_count": len(new_traces),
                "burst": burst,
                "traces": new_traces,
            })

            if clear:
                max_ts = max(t.get("timestamp", 0) for t in new_traces)
                registry.update_cursor(sub["sub_id"], max_ts, [])

        except Exception as e:
            typer.secho(f"Error fetching {sub['correlation_id']}: {e}", fg="red")
            continue

    if format == "json":
        typer.echo(json.dumps(all_results, indent=2))
        return

    if not all_results:
        typer.secho("No new traces.", fg="yellow")
        return

    for result in all_results:
        alias_str = f" '{result['alias']}'" if result.get("alias") else ""
        typer.secho(
            f"\n[{result['sub_id']}]{alias_str} {result['correlation_id']}:",
            fg="bright_white",
            bold=True,
        )

        burst = result["burst"]
        if expand:
            for trace in result["traces"]:
                _print_stream_trace(trace)
        else:
            if burst["is_burst"]:
                typer.secho(f"  ⚡ BURST: {burst['summary']}", fg="yellow")
                for group in burst["groups"]:
                    src = group.get("source_id", "")
                    count = len(group["traces"])
                    if src:
                        typer.echo(f"    {src}: {count} traces")
            else:
                typer.echo(f"  {burst['summary']}")

    total = sum(r["new_count"] for r in all_results)
    cleared_msg = " (cleared)" if clear else ""
    typer.secho(f"\nTotal: {total} new traces across {len(all_results)} subscriptions{cleared_msg}", fg="bright_blue")


if __name__ == "__main__":
    app()
