"""Tests for AdaptiveTracingManager's long-poll loop.

These cover the cost of the loop, not only its correctness: TraceHub answers
200 IMMEDIATELY whenever the client's ETag does not match its own, and its ETag
moves every time a correlation changes sampling state. A loop that trusted the
server to hold the connection would then spin, which is exactly the busy polling
long-polling exists to remove.
"""

import time

import pytest

from checktrace.client import AdaptiveTracingManager, _parse_retry_after


class FakeResponse:
    def __init__(self, headers=None):
        self.headers = headers or {}


class TestParseRetryAfter:
    def test_reads_the_header(self):
        assert _parse_retry_after(FakeResponse({"retry-after": "42"})) == 42.0

    def test_missing_header_falls_back(self):
        assert _parse_retry_after(FakeResponse()) == 60.0

    def test_garbage_falls_back(self):
        assert _parse_retry_after(FakeResponse({"retry-after": "soon"})) == 60.0

    def test_never_returns_less_than_a_second(self):
        # A server answering "0" must not turn into a retry storm.
        assert _parse_retry_after(FakeResponse({"retry-after": "0"})) == 1.0


@pytest.fixture
def manager(monkeypatch):
    """A manager whose polling thread never starts, so the test drives the loop."""
    monkeypatch.setattr(
        "threading.Thread.start", lambda self: None, raising=False
    )
    m = AdaptiveTracingManager("http://tracehub.invalid")
    yield m
    m._running = False


class TestPollFloor:
    def test_instant_200_is_still_held_to_the_floor(self, manager):
        """The failure this guards: server replies at once, client loops at once."""
        rounds = []

        def instant_200():
            rounds.append(time.time())
            if len(rounds) >= 4:
                manager._running = False
            return 200

        manager._fetch_config = instant_200
        started = time.time()
        manager._poll_loop()

        assert len(rounds) == 4
        elapsed = time.time() - started
        # Three floors sit between four requests; below that the loop is spinning.
        assert elapsed >= 3 * manager._MIN_POLL_INTERVAL, (
            f"four instant replies took only {elapsed:.2f}s — the floor is not holding"
        )

    def test_a_slow_round_pays_no_extra_floor(self, manager):
        """A round that already outlasted the floor must not be delayed again."""
        calls = []

        def slow_round():
            calls.append(1)
            time.sleep(manager._MIN_POLL_INTERVAL + manager._MIN_POLL_JITTER + 0.2)
            if len(calls) >= 2:
                manager._running = False
            return 200

        manager._fetch_config = slow_round
        started = time.time()
        manager._poll_loop()
        elapsed = time.time() - started

        one_round = manager._MIN_POLL_INTERVAL + manager._MIN_POLL_JITTER + 0.2
        # Two slow rounds and nothing else; a wrongly-added floor would show here.
        assert elapsed < 2 * one_round + manager._MIN_POLL_INTERVAL

    def test_no_httpx_stops_the_loop_instead_of_spinning(self, manager):
        """Without httpx no request can ever succeed — the thread must end."""
        manager._fetch_config = lambda: 0
        started = time.time()
        manager._poll_loop()
        assert time.time() - started < 1.0

    def test_error_backs_off_and_falls_to_cold(self, manager):
        """A network error must widen the gap and stop sampling, not retry hot."""
        calls = []

        def failing():
            calls.append(1)
            if len(calls) >= 2:
                manager._running = False
            raise ConnectionError("tracehub unreachable")

        manager._hot_correlations = {"corr-1": 1.0}
        manager._default_rate = 1.0
        manager._fetch_config = failing
        manager._poll_loop()

        assert manager._hot_correlations == {}
        assert manager._default_rate == 0.0
