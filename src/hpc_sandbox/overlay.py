"""Private copy-on-write root filesystems with ``fuse-overlayfs``.

Shared by :class:`~hpc_sandbox.singularity.SingularityProvider` and
:class:`~hpc_sandbox.enroot.EnrootProvider` for both standalone sandboxes and
pod services. Each session mounts its ``rootfs/`` as a ``fuse-overlayfs`` of an
immutable per-image template (lower layer) and a per-session ``overlay/upper``
directory, holds the template's shared users lock until unmount, records the
mount in ``fuse-overlay.json`` before mounting, and unmounts it on stop or
janitor cleanup before deleting the session.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import shutil
import stat
import sys
from pathlib import Path

from . import procfs
from .locks import locked
from .process import run_process
from .sessions import Session, leased
from .templates import hold_template, template_ready
from .types import SandboxError, SandboxStartError

ROOTFS_LAYOUTS = ("copy", "fuse-overlay")
OVERLAY_DIR = (
    "overlay"  # <session>/overlay/{upper,work}: the writable layer of a fuse-overlay rootfs
)
OVERLAY_RECORD = (
    "fuse-overlay.json"  # <session>/fuse-overlay.json: the mount, for teardown and janitors
)
#: A snapshot of a fuse-overlay sandbox: its upper layer (``upper/``), and the template it lies over
#: (``lower``).
OVERLAY_SNAPSHOT_FORMAT = "hpc-sandbox/fuse-overlay-v1"
# The type a fuse-overlayfs mount has in the mount table, the name of its daemon, and where a
# session's (or its trash entry's) rootfs lies.
OVERLAY_FSTYPE = "fuse.fuse-overlayfs"
OVERLAY_DAEMON = "fuse-overlayfs"
_SESSION_ROOTFS = re.compile(r".*/hpcsb-[0-9a-f]{32}(\.[0-9]+-[0-9]+\.[0-9a-f]{8})?/rootfs")
_UNMOUNT_TIMEOUT_S = 30.0
_PROBE_TIMEOUT_S = 5.0  # a live daemon answers statfs at once; a stopped one never does


def _fuse_tools() -> tuple[str, str]:
    mount = shutil.which("fuse-overlayfs")
    if mount is None:
        raise SandboxStartError(
            "the fuse-overlay layout needs fuse-overlayfs and fusermount3 (or fusermount) on PATH"
        )
    return mount, _fusermount()


def _fusermount() -> str:
    """What unmounts an overlay: a janitor needs only this, not fuse-overlayfs."""
    unmount = shutil.which("fusermount3") or shutil.which("fusermount")
    if unmount is None:
        raise SandboxError("unmounting a fuse-overlay needs fusermount3 (or fusermount) on PATH")
    return unmount


async def mount_overlay(
    template: Path, session: Session, *, timeout_s: float, upper_exists: bool = False
) -> None:
    """Mount ``session.rootfs`` as a fuse-overlayfs of ``template`` (read-only lower layer) and the
    session's own ``overlay/upper``, new or (``upper_exists``, a restore) already filled.  The
    record is written first, so a teardown or a janitor unmounts whatever may be mounted."""
    mount, _ = _fuse_tools()
    overlay = session.path / OVERLAY_DIR
    upper, work = overlay / "upper", overlay / "work"
    for directory in (work, session.rootfs) if upper_exists else (upper, work, session.rootfs):
        directory.mkdir(mode=0o700, parents=True)
    for path in (template, upper, work):
        if any(c in str(path) for c in ",:"):
            raise SandboxStartError(f"fuse-overlayfs cannot take a path with ',' or ':': {path}")
    record = {"mountpoint": str(session.rootfs), "lower": str(template), "upper": str(upper)}
    temporary = session.path / f".{OVERLAY_RECORD}.tmp"
    temporary.write_text(json.dumps(record, sort_keys=True) + "\n")
    os.replace(temporary, session.path / OVERLAY_RECORD)
    result = await run_process(
        [mount, "-o", f"lowerdir={template},upperdir={upper},workdir={work}", str(session.rootfs)],
        timeout_s=timeout_s,
    )
    if result.returncode != 0 or result.timed_out:
        raise SandboxStartError(f"could not mount the overlay of {template}: {result.detail()}")


async def mount_leased_overlay(
    lower: Path,
    session: Session,
    leases: dict[Path, int],
    *,
    timeout_s: float,
    upper_exists: bool = False,
) -> None:
    """Hold the template's users lock and mount ``lower`` over ``session.rootfs``.

    Repair uses the same per-template lock to replace a damaged template. Pinning the
    generation before mounting and keeping its users lock in ``leases`` until unmount keeps
    janitors from deleting it; if this process crashes, the FUSE daemon's open lower
    descriptors protect it instead.
    """
    async with locked(lower.parent.parent / f"{lower.parent.name}.lock"):
        if not template_ready(lower.parent):
            raise SandboxStartError(f"the template changed before mounting: {lower}")
        leases[session.path] = await hold_template(lower)
        await mount_overlay(lower, session, timeout_s=timeout_s, upper_exists=upper_exists)


async def unmount_leased_overlay(path: Path, leases: dict[Path, int]) -> bool:
    """Unmount ``path``'s overlay and release its template lease."""
    unmounted = await unmount_overlay(path)
    lease = leases.pop(path, None)
    if lease is not None:
        os.close(lease)
    return unmounted


def _mounted(path: Path) -> bool:
    """Whether something is mounted at ``path`` in this mount namespace.

    The mount table holds real paths, octal-escaped; ``path`` itself is never
    looked up, since a mount whose daemon died answers nothing.
    """
    target = os.path.join(os.path.realpath(path.parent), path.name)
    return any(mount.point == target for mount in procfs.mount_table())


async def unmount_overlay(session_path: Path) -> bool:
    """Unmount a session's fuse-overlay rootfs, if it has one that is mounted; whether one was.

    Raises :class:`SandboxError` if it stays mounted, so the session is kept rather than deleted
    through it."""
    if not (session_path / OVERLAY_RECORD).exists():
        return False
    mountpoint = session_path / "rootfs"  # where mount_overlay mounts, whatever the record says
    if not _mounted(mountpoint):
        return False
    unmount = _fusermount()
    for args in (["-u"], ["-u", "-z"]):
        result = await run_process([unmount, *args, str(mountpoint)], timeout_s=_UNMOUNT_TIMEOUT_S)
        if not _mounted(mountpoint):
            return True
    raise SandboxError(f"could not unmount the overlay at {mountpoint}: {result.detail()}")


async def unmount_dead_overlays() -> list[str]:
    """Unmount this user's session overlays whose fuse-overlayfs died, wherever they lie; returns
    errors.

    A fuse-overlayfs killed with SIGKILL (a job or step whose processes Slurm
    kills, a crash) leaves its mount in the node's mount table, where it
    counts towards fusermount's ``mount_max`` (FUSE mounts of every user on the
    node); with a per-job scratch root, no janitor sweeps its session again.
    An overlay is dead when nobody holds its session's lease, no fuse-overlayfs
    of this user serves its device, and ``statfs`` of it fails with
    ``ENOTCONN``: never ``stat``, which the kernel answers from fuse-overlayfs's
    attribute cache, valid for decades. Probes run in a child process with a
    time limit, since one of a stopped daemon's mount would wait for it.
    """
    mountinfo = await asyncio.to_thread(Path("/proc/self/mountinfo").read_bytes)
    candidates = await asyncio.to_thread(_unserved_overlays, mountinfo)
    dead = [mountpoint for mountpoint in candidates if await _disconnected(mountpoint)]
    if not dead:
        return []
    try:
        unmount = _fusermount()
    except SandboxError as error:
        return [f"cannot unmount {len(dead)} dead overlays: {error}"]
    errors = []
    for mountpoint in dead:
        result = await run_process([unmount, "-u", "-z", mountpoint], timeout_s=_UNMOUNT_TIMEOUT_S)
        if (result.returncode != 0 or result.timed_out) and _mounted(Path(mountpoint)):
            errors.append(f"could not unmount the dead overlay at {mountpoint}: {result.detail()}")
    return errors


def _unserved_overlays(mountinfo: str | bytes) -> list[str]:
    """This user's session overlays that nobody's lease holds and no fuse-overlayfs of this user
    serves."""
    mounts = procfs.mounts(mountinfo)
    owner = f"user_id={os.getuid()}"
    served_paths = _served_overlays()
    served = {mount.device for mount in mounts if mount.point in served_paths}
    return [
        mount.point
        for mount in mounts
        if mount.fstype == OVERLAY_FSTYPE
        and owner in mount.options.split(",")
        and _SESSION_ROOTFS.fullmatch(mount.point)
        and mount.device not in served  # a mount shows up at every place it propagated to
        and _private_directory(Path(mount.point).parent)
        and not leased(Path(mount.point).parent)
    ]


def _private_directory(path: Path) -> bool:
    """Whether ``path`` is a directory of this uid's that only it may enter: a session's."""
    try:
        info = path.lstat()
    except OSError:
        return False
    return stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077


async def _disconnected(mountpoint: str) -> bool:
    """Whether ``mountpoint``'s FUSE daemon is gone: its ``statfs`` fails with ``ENOTCONN``."""
    probe = (
        "import errno, os, sys\n"
        "try:\n    os.statvfs(sys.argv[1])\n"
        "except OSError as error:\n    sys.exit(3 if error.errno == errno.ENOTCONN else 1)"
    )
    result = await run_process(
        [sys.executable, "-I", "-S", "-c", probe, mountpoint], timeout_s=_PROBE_TIMEOUT_S
    )
    return result.returncode == 3 and not result.timed_out


def _served_overlays() -> set[str]:
    """The real paths of the mount points this user's fuse-overlayfs processes serve."""
    served = set()
    for argv in _overlay_daemons().values():
        target = argv[-1]
        served.add(
            os.path.join(os.path.realpath(os.path.dirname(target)), os.path.basename(target))
        )
    return served


def _overlay_daemons() -> dict[int, list[str]]:
    """This user's fuse-overlayfs processes, and their arguments."""
    daemons = {}
    for entry in os.scandir("/proc"):
        if not entry.name.isdigit():
            continue
        try:
            if entry.stat().st_uid != os.getuid():
                continue
        except OSError:
            continue
        argv = procfs.argv(int(entry.name))
        if argv and len(argv) > 1 and os.path.basename(argv[0]) == OVERLAY_DAEMON:
            daemons[int(entry.name)] = argv
    return daemons


def _overlay_layers() -> list[Path]:
    """The directories this user's fuse-overlayfs processes hold open, their layers among
    them, under their current names."""
    layers = []
    for pid in _overlay_daemons():
        with contextlib.suppress(OSError):
            for descriptor in os.scandir(f"/proc/{pid}/fd"):
                with contextlib.suppress(OSError):
                    target = os.readlink(descriptor.path)
                    if target.startswith("/"):
                        layers.append(Path(target))
    return layers
