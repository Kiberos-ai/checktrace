"""
Script: subscriptions.py
Created: 2026-02-21
Purpose: Subscription registry for TraceHub Agent Senses - CRUD, locking, staleness, burst grouping
Keywords: subscription, registry, tracehub, correlation, cursor, burst
Status: active
Changelog:
  - 2026-02-21: Initial version
See-Also: .claude/CLAUDE.md ##Управление скриптами
"""

import contextlib
import fcntl
import json
import os
import tempfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _now_ts() -> float:
    return datetime.now(timezone.utc).timestamp() * 1000


def _gen_sub_id() -> str:
    return f"sub-{os.urandom(4).hex()}"


_EMPTY_REGISTRY: dict[str, Any] = {
    "subscriptions": [],
    "correlation_registry": {},
    "global_settings": {
        "max_subscriptions": 10,
        "cleanup_inactive_after_hours": 24,
        "stale_detection": {
            "warn_after_hours": 4,
            "auto_deactivate_after_hours": 24,
        },
    },
}


class SubscriptionRegistry:
    def __init__(self, registry_path: Optional[Path] = None):
        if registry_path is not None:
            self._path = Path(registry_path)
        else:
            self._path = self._resolve_registry_path() / "tracehub-subscriptions.json"

    def _load(self) -> dict:
        if not self._path.exists():
            return json.loads(json.dumps(_EMPTY_REGISTRY))
        try:
            with open(self._path) as f:
                fcntl.flock(f.fileno(), fcntl.LOCK_SH)
                try:
                    return json.load(f)
                finally:
                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        except (json.JSONDecodeError, OSError):
            return json.loads(json.dumps(_EMPTY_REGISTRY))

    def _save(self, data: dict) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp_fd, tmp_path_str = tempfile.mkstemp(
            dir=str(self._path.parent), suffix=".tmp"
        )
        tmp_path = Path(tmp_path_str)
        try:
            with os.fdopen(tmp_fd, "w") as f:
                fcntl.flock(f.fileno(), fcntl.LOCK_EX)
                try:
                    json.dump(data, f, indent=2)
                finally:
                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
            tmp_path.rename(self._path)
        except OSError:
            with contextlib.suppress(OSError):
                tmp_path.unlink(missing_ok=True)

    def subscribe(
        self,
        correlation_id: str,
        alias: Optional[str] = None,
        session_id: Optional[str] = None,
        project_path: Optional[str] = None,
        project_slug: Optional[str] = None,
        cwd: Optional[str] = None,
        tracehub_url: str = "",
        tracehub_secret: str = "",
        source_ids: Optional[list] = None,
        tags: Optional[list] = None,
        severity_min: Optional[str] = None,
    ) -> dict:
        data = self._load()
        subs = data.setdefault("subscriptions", [])
        corr_reg = data.setdefault("correlation_registry", {})

        existing = None
        for s in subs:
            if (
                s.get("correlation_id") == correlation_id
                and s.get("subscribed_from", {}).get("session_id") == session_id
                and s.get("active")
            ):
                existing = s
                break

        now = _now_iso()

        if existing is not None:
            if alias is not None:
                existing["alias"] = alias
            existing["filters"] = {
                "source_ids": source_ids or existing["filters"].get("source_ids", []),
                "tags": tags or existing["filters"].get("tags", []),
                "severity_min": severity_min or existing["filters"].get("severity_min"),
            }
            entry = existing
        else:
            entry = {
                "sub_id": _gen_sub_id(),
                "alias": alias,
                "correlation_id": correlation_id,
                "created_at": now,
                "subscribed_from": {
                    "session_id": session_id,
                    "project_slug": project_slug,
                    "project_path": project_path,
                    "cwd_at_subscribe": cwd,
                },
                "tracehub_url": tracehub_url,
                "tracehub_secret": tracehub_secret,
                "filters": {
                    "source_ids": source_ids or [],
                    "tags": tags or [],
                    "severity_min": severity_min,
                },
                "cursor": {
                    "last_ts": 0,
                    "seen_trace_ids": [],
                },
                "settings": {
                    "max_summary_lines": 5,
                    "burst_threshold": 10,
                    "burst_window_sec": 5,
                    "poll_cooldown_sec": 10,
                },
                "active": True,
                "deactivated_at": None,
            }
            subs.append(entry)

        cr = corr_reg.get(correlation_id, {})
        cr["alias"] = alias or cr.get("alias")
        cr["first_seen"] = cr.get("first_seen", now)
        cr["source_ids"] = source_ids or cr.get("source_ids", [])
        cr["project_name"] = project_slug or cr.get("project_name")
        cr["trace_count"] = cr.get("trace_count", 0)
        cr["last_activity"] = now
        corr_reg[correlation_id] = cr

        self._save(data)
        return entry

    def unsubscribe(
        self,
        correlation_id: Optional[str] = None,
        alias: Optional[str] = None,
        session_id: Optional[str] = None,
        project_path: Optional[str] = None,
        force_global: bool = False,
    ) -> list:
        data = self._load()
        subs = data.get("subscriptions", [])
        now = _now_iso()
        deactivated = []

        for s in subs:
            if not s.get("active"):
                continue

            if not force_global:
                sf = s.get("subscribed_from", {})
                if session_id and sf.get("session_id") != session_id:
                    continue
                if project_path and sf.get("project_path") != project_path:
                    continue

            if correlation_id is not None:
                if s.get("correlation_id") != correlation_id:
                    continue
            elif alias is not None:
                if s.get("alias") != alias:
                    continue
            else:
                if not force_global:
                    sf = s.get("subscribed_from", {})
                    if not session_id and not project_path:
                        continue

            s["active"] = False
            s["deactivated_at"] = now
            deactivated.append(s["sub_id"])

        self._save(data)
        return deactivated

    def get_active_for_session(
        self, session_id: str, project_path: Optional[str] = None
    ) -> list:
        data = self._load()
        result = []
        for s in data.get("subscriptions", []):
            if not s.get("active"):
                continue
            sf = s.get("subscribed_from", {})
            if sf.get("session_id") != session_id:
                continue
            if project_path and sf.get("project_path") != project_path:
                continue
            result.append(s)
        return result

    def get_all_active(self) -> list:
        data = self._load()
        return [s for s in data.get("subscriptions", []) if s.get("active")]

    def update_cursor(
        self, sub_id: str, last_ts: float, seen_trace_ids: list
    ) -> None:
        data = self._load()
        for s in data.get("subscriptions", []):
            if s.get("sub_id") == sub_id:
                s["cursor"] = {
                    "last_ts": last_ts,
                    "seen_trace_ids": seen_trace_ids,
                }
                break
        self._save(data)

    def detect_stale(
        self, warn_hours: float = 4.0, deactivate_hours: float = 24.0
    ) -> list:
        data = self._load()
        now = datetime.now(timezone.utc)
        stale = []

        for s in data.get("subscriptions", []):
            if not s.get("active"):
                continue
            created = datetime.fromisoformat(s["created_at"])
            age_hours = (now - created).total_seconds() / 3600

            if age_hours >= deactivate_hours:
                stale.append(
                    {"subscription": s, "reason": "auto_deactivate", "age_hours": age_hours}
                )
            elif age_hours >= warn_hours:
                stale.append(
                    {"subscription": s, "reason": "warn_stale", "age_hours": age_hours}
                )

        return stale

    @staticmethod
    def group_traces_for_burst(
        traces: list, threshold: int = 10, window_sec: float = 5.0
    ) -> dict:
        total = len(traces)
        if total < threshold:
            return {
                "is_burst": False,
                "groups": [{"traces": traces}],
                "total_count": total,
                "summary": f"{total} traces",
            }

        timestamps = []
        for t in traces:
            ts = t.get("timestamp") or t.get("ts") or 0
            timestamps.append(float(ts))

        time_range = (max(timestamps) - min(timestamps)) / 1000.0 if timestamps else 0.0

        by_source: dict[str, list] = defaultdict(list)
        for t in traces:
            src = t.get("source_id", "unknown")
            by_source[src].append(t)

        groups = [{"source_id": k, "traces": v} for k, v in by_source.items()]
        parts = [f"{len(v)} {k}" for k, v in by_source.items()]
        summary = f"{total} traces ({', '.join(parts)}) in {time_range:.1f}s"

        return {
            "is_burst": True,
            "groups": groups,
            "total_count": total,
            "summary": summary,
        }

    @staticmethod
    def _resolve_registry_path(cwd: Optional[str] = None) -> Path:
        if cwd:
            candidate = Path(cwd) / ".claude" / "hooks" / "state"
            if candidate.parent.exists():
                candidate.mkdir(parents=True, exist_ok=True)
                return candidate

        home_state = Path.home() / ".claude" / "hooks" / "state"
        home_state.mkdir(parents=True, exist_ok=True)
        return home_state
