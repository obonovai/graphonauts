"""Shared utilities: monitors, terminal output, container lifecycle.

Matplotlib backend is forced to ``Agg`` here, before any of the
monitor modules import ``pyplot``. The benchmark runner only saves
PNGs to disk via ``Figure.savefig`` -- never opens an interactive
window -- so a headless raster backend with no display dependency is
the right fit for Docker/CI. ``Agg`` also sidesteps Matplotlib's
default macOS backend (``MacOSX``), which refuses to operate off the
main thread and raises a hard ``NSException`` when a Figure is
constructed anywhere but the main thread -- a hazard given the
worker-thread work the monitors and wrapped-async clients perform.
``Agg`` carries no such thread restriction.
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
