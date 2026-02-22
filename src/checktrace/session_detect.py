"""
Script: session_detect.py
Created: 2026-02-21
Purpose: PID-based session_id detection for multi-agent Claude Code CLI
Keywords: session, pid, detection, multi-agent, claude
Status: active
Changelog:
  - 2026-02-21: Initial version
See-Also: .claude/CLAUDE.md ##Управление скриптами
"""

import contextlib
import fcntl
import json
import os
from pathlib import Path
from typing import Any, Optional

# Default state directory for hook state files
DEFAULT_STATE_DIR = Path.home() / ".claude" / "hooks" / "state"
PID_SESSION_MAP_FILE = "pid-session-map.json"


def _find_claude_parent_pid(pid: Optional[int] = None) -> Optional[int]:
    """Walk /proc/{pid}/comm up the process tree to find 'claude' parent.

    Works on Linux only (/proc filesystem required).
    Returns claude process PID or None if not found.
    """
    if pid is None:
        pid = os.getpid()

    visited = set()  # Prevent infinite loops
    while pid > 1 and pid not in visited:
        visited.add(pid)
        try:
            comm = Path(f"/proc/{pid}/comm").read_text().strip()
            if comm == "claude":
                return pid
            # Read ppid from /proc/{pid}/stat (field 4)
            stat = Path(f"/proc/{pid}/stat").read_text()
            pid = int(stat.split()[3])
        except (FileNotFoundError, ValueError, IndexError, PermissionError):
            break
    return None


def _load_pid_session_map(state_dir: Path) -> dict[str, Any]:
    """Load PID->session mapping with shared file lock."""
    map_path = state_dir / PID_SESSION_MAP_FILE
    if not map_path.exists():
        return {}
    try:
        with open(map_path) as f:
            fcntl.flock(f.fileno(), fcntl.LOCK_SH)
            try:
                return json.load(f)
            finally:
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
    except (json.JSONDecodeError, OSError):
        return {}


def _save_pid_session_map(state_dir: Path, data: dict[str, Any]) -> None:
    """Save PID->session mapping with exclusive file lock. Atomic via temp+rename."""
    state_dir.mkdir(parents=True, exist_ok=True)
    map_path = state_dir / PID_SESSION_MAP_FILE
    tmp_path = map_path.with_suffix(".tmp")
    try:
        with open(tmp_path, "w") as f:
            fcntl.flock(f.fileno(), fcntl.LOCK_EX)
            try:
                json.dump(data, f, indent=2)
            finally:
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        tmp_path.rename(map_path)
    except OSError:
        # Best effort - don't crash
        with contextlib.suppress(OSError):
            tmp_path.unlink(missing_ok=True)


def _cleanup_stale_pids(pid_map: dict[str, Any]) -> dict[str, Any]:
    """Remove entries where the process no longer exists."""
    cleaned = {}
    for pid_str, entry in pid_map.items():
        try:
            pid = int(pid_str)
            if Path(f"/proc/{pid}/comm").exists():
                cleaned[pid_str] = entry
        except (ValueError, OSError):
            pass  # Skip invalid entries
    return cleaned


def update_pid_session_map(
    session_id: str,
    cwd: str,
    state_dir: Optional[Path] = None,
) -> None:
    """Called by HOOK: update PID->session_id mapping.

    Finds Claude parent PID of current process, writes mapping.
    Also cleans stale PIDs.
    """
    if state_dir is None:
        state_dir = DEFAULT_STATE_DIR

    claude_pid = _find_claude_parent_pid()
    if claude_pid is None:
        return  # Not running under Claude - skip silently

    pid_map = _load_pid_session_map(state_dir)
    pid_map = _cleanup_stale_pids(pid_map)

    from datetime import datetime, timezone
    pid_map[str(claude_pid)] = {
        "session_id": session_id,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "cwd": cwd,
    }

    _save_pid_session_map(state_dir, pid_map)


def _fallback_mtime_detection(state_dir: Optional[Path] = None) -> Optional[str]:
    """Fallback: find session from most recent context-monitor-state-*.json by mtime.

    Unreliable with multi-agent but works for single-agent environments.
    """
    if state_dir is None:
        state_dir = DEFAULT_STATE_DIR

    if not state_dir.exists():
        return None

    monitor_files = list(state_dir.glob("context-monitor-state-*.json"))
    if not monitor_files:
        return None

    monitor_files.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    newest = monitor_files[0]
    session_id = newest.stem.replace("context-monitor-state-", "")
    if session_id and len(session_id) == 36:
        return session_id
    return None


def detect_session_id(state_dir: Optional[Path] = None) -> Optional[str]:
    """Called by CLI: detect current session_id.

    Priority:
    1. PID-based: find Claude parent PID -> lookup in pid-session-map.json
    2. Fallback: most recent context-monitor-state-*.json by mtime

    Returns session UUID or None.
    """
    if state_dir is None:
        state_dir = DEFAULT_STATE_DIR

    # Method 1: PID-based (reliable for multi-agent)
    claude_pid = _find_claude_parent_pid()
    if claude_pid is not None:
        pid_map = _load_pid_session_map(state_dir)
        entry = pid_map.get(str(claude_pid))
        if entry and "session_id" in entry:
            return entry["session_id"]

    # Method 2: mtime fallback (single-agent only)
    return _fallback_mtime_detection(state_dir)
