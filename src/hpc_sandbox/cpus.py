"""CPU affinity selection and pinning for sandboxes and pod services without cgroups.

When cgroup limits are not active, a sandbox or pod service whose spec sets ``cpus``
is pinned with ``os.sched_setaffinity`` to ``ceil(cpus)`` of the CPUs this process may
use, choosing the ones your live sandboxes and pod services on this node use least.
"""

from __future__ import annotations

import math
import os
import random
import re
from collections import Counter
from pathlib import Path

from . import procfs
from .anchor import cpu_list, pin_command
from .sessions import NAME_PREFIX

ANCHOR_SCRIPT = Path(__file__).with_name("anchor.py")
#: On the scratch root: held while a start chooses its CPUs and starts its process.
CPU_LOCK = "cpus.lock"
_SANDBOX_ID = re.compile(rf"{re.escape(NAME_PREFIX)}[0-9a-f]{{32}}")
_INSTANCE_ID = re.compile(rf"\[({re.escape(NAME_PREFIX)}[0-9a-f]{{32}})\]")

__all__ = ["ANCHOR_SCRIPT", "CPU_LOCK", "choose_cpus", "cpus_in_use", "pin_command"]


def _anchor_sandbox_cpus(arguments: list[str], pid: int) -> tuple[str, set[int]] | None:
    """The sandbox ID and CPUs of a container-owning ``anchor.py`` process, or None."""
    index = arguments.index(str(ANCHOR_SCRIPT))
    rest = arguments[index + 1 :]
    if len(rest) >= 4 and rest[0] == "pin" and rest[2] == "--":
        command = rest[3:]
        if "instance" in command and "start" in command and _SANDBOX_ID.fullmatch(command[-1]):
            return command[-1], cpu_list(rest[1])
        return None
    if len(rest) < 4 or "--" not in rest[2:]:
        return None
    mode = rest[1]
    separator = rest.index("--", 2)
    options, command = rest[2:separator], rest[separator + 1 :]
    if not command:
        return None
    if mode in ("exec", "gvisor-service", "host", "none"):
        sandbox_id = command[-1] if _SANDBOX_ID.fullmatch(command[-1]) else None
    elif mode == "join":
        # Non-idle Singularity pod services carry the sandbox ID inside their rootfs/bind paths
        # (e.g. /scratch/.../hpcsb-<hex>/rootfs) rather than as a bare argument.
        sandbox_id = next(
            (match[0] for arg in command if (match := _SANDBOX_ID.search(arg))),
            None,
        )
    else:
        return None
    if sandbox_id is None:
        return None
    if "--cpus" in options:
        cpus = cpu_list(options[options.index("--cpus") + 1])
    else:
        cpus = set(os.sched_getaffinity(pid))
    return sandbox_id, cpus


def _process_sandbox_cpus(arguments: list[str], pid: int) -> tuple[str, set[int]] | None:
    """The sandbox ID and CPUs of one live process of yours, or None if it is not a sandbox."""
    if str(ANCHOR_SCRIPT) in arguments:
        return _anchor_sandbox_cpus(arguments, pid)
    if "--rootless" in arguments and _SANDBOX_ID.fullmatch(arguments[-1]):
        return arguments[-1], set(os.sched_getaffinity(pid))
    if "instance" in arguments and "start" in arguments and _SANDBOX_ID.fullmatch(arguments[-1]):
        return arguments[-1], set(os.sched_getaffinity(pid))
    joined = " ".join(arguments)
    if any(title in joined for title in procfs.INSTANCE_TITLES):
        if match := _INSTANCE_ID.search(joined):
            return match[1], set(os.sched_getaffinity(pid))
    return None


def cpus_in_use() -> Counter[int]:
    """How many of your live sandboxes and pod services on this node may run on each CPU.

    A sandbox or service is known by its launcher (whose ``--cpus`` or ``pin`` list says
    its CPUs until the runtime starts), by its running Singularity/Apptainer instance
    process, or by its running ``runsc --rootless`` process, each counted once by ID.
    """
    sandboxes: dict[str, set[int]] = {}
    for entry in os.scandir("/proc"):
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        arguments = procfs.argv(pid)
        if not arguments or procfs.owned_live_start_time(pid) is None:
            continue
        try:
            found = _process_sandbox_cpus(arguments, pid)
        except (OSError, ValueError, IndexError):
            continue
        if found is not None:
            sandbox_id, cpus = found
            sandboxes.setdefault(sandbox_id, cpus)
    load: Counter[int] = Counter()
    for cpus in sandboxes.values():
        load.update(cpus)
    return load


def choose_cpus(cpus: float) -> list[int] | None:
    """The CPUs a sandbox or service with ``cpus`` runs on: as many as ``cpus`` rounded up,
    of those this process may use, picking the ones your sandboxes on this node use least
    (:func:`cpus_in_use`) and, among those, from a random one on; None for all of them."""
    allowed = sorted(os.sched_getaffinity(0))
    count = math.ceil(cpus)
    if count >= len(allowed):
        return None
    load = cpus_in_use()
    offset = random.randrange(len(allowed))  # noqa: S311 - spreads ties, no secret
    order = allowed[offset:] + allowed[:offset]
    return sorted(sorted(order, key=lambda cpu: load[cpu])[:count])
