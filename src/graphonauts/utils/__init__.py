"""Shared utilities: monitors, terminal output, container lifecycle.

Matplotlib backend is forced to ``Agg`` here, before any of the
monitor modules import ``pyplot``. The benchmark runner only saves
PNGs to disk via ``Figure.savefig`` -- never opens an interactive
window -- and the sync runner path drives ``plot()`` from inside
``asyncio.to_thread``, on a worker thread. Matplotlib's default
backend on macOS (``MacOSX``) refuses to operate off the main
thread and emits a ``UserWarning`` followed by a hard ``NSException``
when a worker thread tries to construct a Figure. ``Agg`` is a
headless raster backend with no thread restriction, which is the
right fit for this project's plot-to-file usage.
"""

import matplotlib

matplotlib.use("Agg")

from graphonauts.utils.client_memory_monitor import ClientMemoryMonitor  # noqa: E402
from graphonauts.utils.container_manager import ContainerManager  # noqa: E402
from graphonauts.utils.multi_server_memory_monitor import MultiServerMemoryMonitor  # noqa: E402
from graphonauts.utils.server_memory_monitor import MemoryDataPoint, ServerMemoryMonitor  # noqa: E402
from graphonauts.utils.time_monitor import TimeMonitor  # noqa: E402

__all__ = [
    "ClientMemoryMonitor",
    "ContainerManager",
    "MemoryDataPoint",
    "MultiServerMemoryMonitor",
    "ServerMemoryMonitor",
    "TimeMonitor",
]
