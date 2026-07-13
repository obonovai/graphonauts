"""Unit tests for ``ContainerManager``'s post-cache-drop memory settle.

``restart_and_wait`` ends by dropping the host page cache. Right after that
drop, cgroup ``inactive_file`` is reset toward 0 while ``usage`` is still high,
so the cache-adjusted reading (``usage - inactive_file``) is transiently
inflated and only reconverges over several seconds. Sampling the cold baseline
inside that spike inflates it, and since the memory monitor's ``peak`` can only
climb above ``baseline`` the reported ``usage`` gets floored at 0.

``_wait_for_memory_settle`` blocks until the reading stabilises so the baseline
is taken on the settled floor instead. These tests drive it with a scripted
stats sequence and a fake clock -- no Docker daemon and no real sleeping.
"""

import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

import docker
from graphonauts.utils import container_manager
from graphonauts.utils.container_manager import ContainerManager


class FakeContainer:
    """Container stub whose ``.stats`` replays a scripted memory sequence (MB).

    ``inactive_file`` is held at 0 so the cache-adjusted reading equals
    ``usage``; the scripted values are therefore the settled/unsettled memory
    curve directly. Once the sequence is exhausted the last value is held.
    """

    def __init__(self, usage_mb_sequence: Sequence[float]) -> None:
        self._sequence = list(usage_mb_sequence)
        self.stats_calls = 0

    def stats(self, stream: bool = False) -> dict[str, Any]:
        idx = min(self.stats_calls, len(self._sequence) - 1)
        self.stats_calls += 1
        usage = int(self._sequence[idx] * 1024 * 1024)
        return {"memory_stats": {"usage": usage, "stats": {"inactive_file": 0}}}


@pytest.fixture
def manager(monkeypatch: pytest.MonkeyPatch) -> ContainerManager:
    """A ``ContainerManager`` built without touching a Docker daemon."""
    monkeypatch.setattr(docker, "from_env", lambda: object())
    return ContainerManager(compose_path=Path("unused.yml"), container_name="c")


@pytest.fixture
def _fake_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace ``time.time``/``time.sleep`` with a deterministic advancing clock.

    ``container_manager`` imports the stdlib ``time`` module, so patching the
    module's ``time``/``sleep`` here drives the settle loop deterministically
    without any real waiting.
    """
    state = {"t": 0.0}
    monkeypatch.setattr(time, "time", lambda: state["t"])
    monkeypatch.setattr(time, "sleep", lambda s: state.__setitem__("t", state["t"] + s))


@pytest.mark.usefixtures("_fake_clock")
def test_returns_once_memory_stabilises(manager: ContainerManager) -> None:
    # Decaying then flat: the last two deltas (660->655->655) fall below the
    # threshold, so it settles on the 6th sample rather than at t=0 (inflated)
    # or only after exhausting the whole sequence.
    container = FakeContainer([1364, 1135, 800, 660, 655, 655, 655])
    manager._wait_for_memory_settle(container)
    assert container.stats_calls == 6


@pytest.mark.usefixtures("_fake_clock")
def test_gives_up_at_max_wait_when_never_stable(manager: ContainerManager) -> None:
    # Monotonic decay that never flattens: must exit via the time cap, not hang.
    ever_decreasing = [1000 - 30 * i for i in range(10_000)]
    container = FakeContainer(ever_decreasing)
    manager._wait_for_memory_settle(container)
    max_polls = container_manager.MEMORY_SETTLE_MAX_S / container_manager.MEMORY_SETTLE_POLL_S
    assert container.stats_calls <= max_polls + 1
