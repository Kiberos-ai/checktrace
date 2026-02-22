"""Tests for checktrace subscriptions, session_detect, and TraceEntry."""


import pytest

from checktrace.client import TraceEntry
from checktrace.subscriptions import SubscriptionRegistry


@pytest.fixture
def registry(tmp_path):
    """Create a SubscriptionRegistry with a temp registry file."""
    return SubscriptionRegistry(registry_path=tmp_path / "test-registry.json")


class TestSubscribe:
    def test_subscribe_creates_entry(self, registry):
        entry = registry.subscribe(
            correlation_id="corr-001",
            alias="my-flow",
            session_id="sess-aaa",
            project_path="/tmp/proj",
            project_slug="proj",
            tracehub_url="http://tracehub:8099",
            tracehub_secret="secret",
        )
        assert entry["sub_id"].startswith("sub-")
        assert entry["alias"] == "my-flow"
        assert entry["correlation_id"] == "corr-001"
        assert entry["active"] is True
        assert entry["cursor"]["last_ts"] == 0
        assert entry["subscribed_from"]["session_id"] == "sess-aaa"

    def test_duplicate_subscribe_updates(self, registry):
        registry.subscribe(
            correlation_id="corr-001", alias="v1", session_id="sess-aaa",
            tracehub_url="http://x", tracehub_secret="s",
        )
        entry2 = registry.subscribe(
            correlation_id="corr-001", alias="v2", session_id="sess-aaa",
            tracehub_url="http://x", tracehub_secret="s",
        )
        assert entry2["alias"] == "v2"
        # Should still be one active subscription
        active = registry.get_all_active()
        assert len(active) == 1

    def test_subscribe_different_sessions_creates_separate(self, registry):
        registry.subscribe(correlation_id="corr-001", session_id="sess-aaa",
                           tracehub_url="http://x", tracehub_secret="s")
        registry.subscribe(correlation_id="corr-001", session_id="sess-bbb",
                           tracehub_url="http://x", tracehub_secret="s")
        active = registry.get_all_active()
        assert len(active) == 2


class TestUnsubscribe:
    def test_unsubscribe_by_corr_id_deactivates(self, registry):
        registry.subscribe(correlation_id="corr-001", session_id="sess-aaa",
                           tracehub_url="http://x", tracehub_secret="s")
        deactivated = registry.unsubscribe(correlation_id="corr-001", session_id="sess-aaa")
        assert len(deactivated) == 1
        # Entry still exists but inactive
        data = registry._load()
        assert len(data["subscriptions"]) == 1
        assert data["subscriptions"][0]["active"] is False
        assert data["subscriptions"][0]["deactivated_at"] is not None

    def test_unsubscribe_by_alias(self, registry):
        registry.subscribe(correlation_id="corr-001", alias="my-flow",
                           session_id="sess-aaa", tracehub_url="http://x", tracehub_secret="s")
        deactivated = registry.unsubscribe(alias="my-flow", session_id="sess-aaa")
        assert len(deactivated) == 1

    def test_unsubscribe_all_scoped_to_session(self, registry):
        registry.subscribe(correlation_id="corr-001", session_id="sess-aaa",
                           tracehub_url="http://x", tracehub_secret="s")
        registry.subscribe(correlation_id="corr-002", session_id="sess-aaa",
                           tracehub_url="http://x", tracehub_secret="s")
        registry.subscribe(correlation_id="corr-003", session_id="sess-bbb",
                           tracehub_url="http://x", tracehub_secret="s")
        # Unsubscribe all for sess-aaa
        deactivated = registry.unsubscribe(session_id="sess-aaa")
        assert len(deactivated) == 2
        # sess-bbb still active
        active = registry.get_all_active()
        assert len(active) == 1
        assert active[0]["subscribed_from"]["session_id"] == "sess-bbb"

    def test_force_global_affects_all(self, registry):
        registry.subscribe(correlation_id="corr-001", session_id="sess-aaa",
                           tracehub_url="http://x", tracehub_secret="s")
        registry.subscribe(correlation_id="corr-002", session_id="sess-bbb",
                           tracehub_url="http://x", tracehub_secret="s")
        deactivated = registry.unsubscribe(force_global=True)
        assert len(deactivated) == 2


class TestGetActive:
    def test_get_active_for_session(self, registry):
        registry.subscribe(correlation_id="corr-001", session_id="sess-aaa",
                           tracehub_url="http://x", tracehub_secret="s")
        registry.subscribe(correlation_id="corr-002", session_id="sess-bbb",
                           tracehub_url="http://x", tracehub_secret="s")
        result = registry.get_active_for_session("sess-aaa")
        assert len(result) == 1
        assert result[0]["correlation_id"] == "corr-001"


class TestCursor:
    def test_cursor_update_persists(self, registry):
        entry = registry.subscribe(correlation_id="corr-001", session_id="sess-aaa",
                                   tracehub_url="http://x", tracehub_secret="s")
        registry.update_cursor(entry["sub_id"], last_ts=12345.0, seen_trace_ids=["t1", "t2"])
        active = registry.get_active_for_session("sess-aaa")
        assert active[0]["cursor"]["last_ts"] == 12345.0
        assert active[0]["cursor"]["seen_trace_ids"] == ["t1", "t2"]


class TestStaleDetection:
    def test_detect_stale_by_age(self, registry):
        registry.subscribe(correlation_id="corr-001", session_id="sess-aaa",
                           tracehub_url="http://x", tracehub_secret="s")
        # With very low thresholds, fresh entry should NOT be stale
        stale = registry.detect_stale(warn_hours=1000, deactivate_hours=2000)
        assert len(stale) == 0

        # With zero threshold, everything is stale
        stale = registry.detect_stale(warn_hours=0, deactivate_hours=0)
        assert len(stale) >= 1


class TestBurstGrouping:
    def test_below_threshold_not_burst(self):
        traces = [{"source_id": "WK", "timestamp": i * 1000} for i in range(5)]
        result = SubscriptionRegistry.group_traces_for_burst(traces, threshold=10)
        assert result["is_burst"] is False
        assert result["total_count"] == 5

    def test_above_threshold_is_burst(self):
        traces = [{"source_id": "WK", "timestamp": i * 100} for i in range(15)]
        result = SubscriptionRegistry.group_traces_for_burst(traces, threshold=10)
        assert result["is_burst"] is True
        assert result["total_count"] == 15
        assert "WK" in result["summary"]


class TestTraceEntryProjectName:
    def test_project_name_in_to_dict(self):
        entry = TraceEntry(
            source_id="MA",
            correlation_id="c1",
            timestamp=0,
            suffix="abc",
            direction="->",
            operation="POST",
            endpoint="/api",
            project_name="torq",
        )
        d = entry.to_dict()
        assert d["project_name"] == "torq"

    def test_project_name_default_empty(self):
        entry = TraceEntry(
            source_id="MA",
            correlation_id="c1",
            timestamp=0,
            suffix="abc",
            direction="->",
            operation="GET",
            endpoint="/api",
        )
        d = entry.to_dict()
        assert d["project_name"] == ""
