import pytest

from app.utils.backoff import exponential_backoff


def test_exponential_backoff_increases_with_retry_count():
    delays = [exponential_backoff(i, jitter=False) for i in range(4)]
    assert delays == [1.0, 2.0, 4.0, 8.0]


def test_exponential_backoff_respects_max_delay():
    delay = exponential_backoff(10, max_delay=30.0, jitter=False)
    assert delay == 30.0


def test_exponential_backoff_jitter_is_non_negative():
    for _ in range(20):
        assert exponential_backoff(2, jitter=True) >= 0
