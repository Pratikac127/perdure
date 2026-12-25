"""The backoff arithmetic. No database needed."""

from __future__ import annotations

import random

import pytest

from perdure import IMMEDIATE, RetryPolicy


def test_delay_doubles_with_each_attempt() -> None:
    policy = RetryPolicy(base=1.0, factor=2.0, jitter=0.0)
    assert [policy.delay(n) for n in (1, 2, 3, 4, 5)] == [1.0, 2.0, 4.0, 8.0, 16.0]


def test_delay_never_exceeds_the_cap() -> None:
    policy = RetryPolicy(base=1.0, factor=2.0, max_delay=10.0, jitter=0.0)
    assert policy.delay(4) == 8.0
    assert policy.delay(5) == 10.0
    assert policy.delay(50) == 10.0


def test_a_huge_attempt_number_does_not_overflow() -> None:
    policy = RetryPolicy(base=1.0, factor=2.0, max_delay=60.0, jitter=0.0)
    assert policy.delay(100_000) == 60.0


def test_jitter_stays_within_its_share() -> None:
    policy = RetryPolicy(base=8.0, factor=1.0, jitter=0.25)
    rng = random.Random(1234)
    delays = [policy.delay(1, rng) for _ in range(2_000)]
    assert min(delays) >= 6.0
    assert max(delays) <= 10.0
    # The values are spread out, not all the same.
    assert max(delays) - min(delays) > 3.0


def test_jitter_is_reproducible_with_a_seeded_generator() -> None:
    policy = RetryPolicy()
    assert policy.delay(3, random.Random(7)) == policy.delay(3, random.Random(7))


def test_immediate_policy_never_waits() -> None:
    assert [IMMEDIATE.delay(n) for n in (1, 2, 10)] == [0.0, 0.0, 0.0]


def test_attempts_start_at_one() -> None:
    with pytest.raises(ValueError):
        RetryPolicy().delay(0)


@pytest.mark.parametrize(
    "settings",
    [
        {"base": -1.0},
        {"factor": 0.5},
        {"max_delay": -1.0},
        {"jitter": -0.1},
        {"jitter": 1.5},
    ],
)
def test_impossible_settings_are_rejected(settings: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        RetryPolicy(**settings)
