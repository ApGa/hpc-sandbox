"""Public data types: the sandbox contract every provider implements.

:class:`SandboxProvider` and :class:`Sandbox` are structural protocols, so
callers can type against them without depending on a particular runtime, and
adapters to other sandbox interfaces only need these field and method names.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Protocol, get_args, runtime_checkable

Network = Literal["host", "none"]


@dataclass
class Mount:
    """A host path bound into the sandbox at ``target``."""

    source: str
    target: str
    read_only: bool = True


@dataclass
class SandboxSpec:
    """What to start: an image plus the per-sandbox runtime settings.

    ``image`` is a remote reference (``docker://repo:tag``, or another one the
    runtime can pull), which is pulled once into the image cache, or a local
    image file: ``.sif`` for Singularity/Apptainer and gVisor, ``.sqsh`` for
    enroot. An ``@sha256:<hex>`` suffix pins it: to a remote image's digest, or
    to a local file's SHA-256. ``cpus`` passes ``--cpus`` when a Singularity
    provider enables ``cgroup_limits``, and otherwise pins the sandbox (and its
    commands) to ``ceil(cpus)`` CPUs via CPU affinity (``sched_setaffinity``);
    ``memory_mb`` arms the memory watchdog. ``labels`` (a run, a task, ...) select sandboxes
    for janitors. ``file_owners`` is the path of a manifest of the owners that
    the image gives its files (``UID GID PATH`` lines), which extraction loses:
    a sandbox whose user namespace maps other users (Singularity's
    ``fakeroot``, a pod service with ``run_as="subids"``) gives those paths
    their owners before any command runs in it, and the others refuse one.
    """

    image: str
    workdir: str = "/app"
    env: dict[str, str] = field(default_factory=dict)
    mounts: list[Mount] = field(default_factory=list)
    network: Network = "host"
    cpus: float | None = None
    memory_mb: int | None = None
    labels: dict[str, str] = field(default_factory=dict)
    file_owners: str | None = None


@dataclass
class ExecResult:
    """The outcome of one command; ``exit_code`` is 124 when it timed out."""

    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool = False


# How a command that could not enter its working directory reports it: exit
# status CWD_ERROR_EXIT_CODE (126, as with `docker exec`), empty stdout, and on
# stderr only the line CWD_ERROR_PREFIX + "<directory>: <reason>", the reason
# being one of CWD_ERROR_REASONS.
CWD_ERROR_EXIT_CODE = 126
CWD_ERROR_PREFIX = "hpc-sandbox: cannot enter the working directory "
CWD_ERROR_REASONS = (
    "it does not exist or cannot be reached",
    "not a directory",
    "permission denied",
)


@dataclass(frozen=True)
class DroppedLink:
    """A symlink a download left out, so that host tools never follow it.

    ``path`` is relative to the download's destination, ``target`` the link's
    text, and ``reason`` one of ``"absolute"``, ``"absolute into the tree"``
    (absolute, but naming something inside the downloaded tree as the
    sandbox sees it), ``"escapes with .."`` (its leading ``..`` climb above
    the destination) or ``"climbs after a name"`` (``a/..`` leads wherever
    ``a`` does).
    """

    path: str
    target: str
    reason: str


@dataclass
class DownloadReport:
    """What a download left out: at most ``DROPPED_LINKS_SHOWN`` links, and how many in all."""

    dropped_links: list[DroppedLink] = field(default_factory=list)
    dropped_total: int = 0


DROPPED_LINKS_SHOWN = 100


@dataclass
class SandboxSnapshot:
    """A point-in-time copy of a sandbox's filesystem state.

    Snapshots capture files (the writable rootfs and the private ``/tmp`` and
    ``/var/tmp``), never processes. ``path`` is a host directory on the node
    that took the snapshot, so it can only be restored there.
    """

    id: str
    provider: str
    path: str
    image: str
    metadata: dict[str, Any] = field(default_factory=dict)


@runtime_checkable
class Sandbox(Protocol):
    id: str

    async def exec(
        self,
        cmd: str | list[str],
        *,
        timeout_s: float | None = None,
        env: dict[str, str] | None = None,
        cwd: str | None = None,
        stdin: bytes | None = None,
    ) -> ExecResult: ...

    async def upload(self, src: str | Path, dst: str) -> None: ...

    async def download(self, src: str, dst: str | Path) -> DownloadReport: ...

    async def snapshot(self) -> SandboxSnapshot: ...

    async def stop(self) -> None: ...


@runtime_checkable
class SandboxProvider(Protocol):
    name: str
    capabilities: frozenset[str]

    async def start(self, spec: SandboxSpec) -> Sandbox: ...

    async def restore(self, snapshot: SandboxSnapshot, spec: SandboxSpec) -> Sandbox: ...


PodNetwork = Literal["none", "egress"]
PodUsers = Literal["single", "subids"]
ServiceHealth = Literal["starting", "healthy", "unhealthy", "exited"]
ServiceRunAs = Literal["root", "caller", "subids"]
ServiceRuntime = Literal["gvisor"]
ServiceSecurebits = Literal["ignore"]
GuestCgroups = Literal["v1", "v2"]
#: The values of :data:`GuestCgroups`, which the gVisor provider and gVisor pod services take.
GUEST_CGROUPS: tuple[str, ...] = get_args(GuestCgroups)


@dataclass
class HealthCheck:
    """A docker-compose healthcheck, run in the service like ``exec``.

    ``test`` is ``["CMD", program, arg...]``, ``["CMD-SHELL", command]`` or a
    shell command. A check that exits 0 within ``timeout_s`` passes. The
    service is healthy after a pass, and unhealthy after ``retries`` failures in
    a row, not counting failures within ``start_period_s`` of the start, during
    which checks run every ``start_interval_s`` instead of ``interval_s``.
    """

    test: list[str] | str
    interval_s: float = 30.0
    timeout_s: float = 30.0
    retries: int = 3
    start_period_s: float = 0.0
    start_interval_s: float = 5.0


@dataclass
class ServiceSpec:
    """One service of a pod.

    ``sandbox`` gives its image, workdir, environment, mounts and limits (its
    ``network`` is ignored: services share the pod's). ``command`` is the full
    argv to run; without one the service keeps running idle, like a sandbox,
    for ``exec`` (the agent's ``main`` service). ``name`` resolves to 127.0.0.1
    in every service and is the service's hostname. ``ulimits`` maps resource
    names (``nofile``, ``stack``...) to ``(soft, hard)``, ``-1`` for unlimited,
    within the hard limits of the host process; ``nproc`` and ``locks`` are
    accepted but not applied (``nproc`` would count every process of the pod,
    and under Docker it does not bind root either). ``run_as`` is who the
    command and the commands entered into the service run as: ``"root"``,
    which is your uid on the host and cannot switch users; ``"caller"``, your
    own uid, not root; or ``"subids"``, root that can switch to the users your
    subordinate ids map, in a pod started with ``users="subids"``.

    ``runtime`` is what runs the service: ``None``, the pod's provider, or
    ``"gvisor"``, gVisor, through the ``gvisor`` option of the pod's provider,
    for a service that asks for root's privileges (Docker's ``privileged``):
    root in it holds every capability towards gVisor's kernel only, and none
    over the pod's network. Its root can switch to any user, so it takes
    ``run_as`` ``"root"`` or ``"subids"``, which mean the same there, in any
    pod. Two settings apply to gVisor services alone: ``securebits="ignore"``
    makes ``prctl(PR_SET_SECUREBITS)`` succeed without setting the bits, which
    gVisor refuses, for software such as go-judge that sets them before it
    runs a program; ``guest_cgroups`` (``"v1"`` or ``"v2"``) mounts gVisor's
    own cgroups at ``/sys/fs/cgroup``, by default as the ``GvisorProvider``
    says.
    """

    name: str
    sandbox: SandboxSpec
    command: list[str] | None = None
    healthcheck: HealthCheck | None = None
    shm_mb: int | None = None
    ulimits: dict[str, tuple[int, int]] = field(default_factory=dict)
    run_as: ServiceRunAs = "root"
    runtime: ServiceRuntime | None = None
    securebits: ServiceSecurebits | None = None
    guest_cgroups: GuestCgroups | None = None


@dataclass
class PodSpec:
    """A group of services sharing one network, like a docker-compose project.

    ``network`` is ``"none"`` (loopback only) or ``"egress"`` (outbound access
    through slirp4netns, never to the host's loopback). Each upstream
    (``{"gateway": "unix:///path/gw.sock"}``) is reachable in every service at
    ``127.0.0.1:<port>``, by default 18080, 18081... in order
    (``upstream_ports`` overrides), relayed to the host's Unix socket.
    ``labels`` select pods for :meth:`reap` and janitors. ``users`` is what
    the pod's user namespace maps: ``"single"``, your uid and gid as root;
    ``"subids"``, also your subordinate ids (``/etc/subuid``,
    ``/etc/subgid``), mapped with ``newuidmap`` and ``newgidmap``, which
    services with ``run_as="subids"`` need. Each port in ``exposes`` is
    reachable from the host through a Unix socket in the pod's directory
    (:attr:`SessionPod.endpoints`), and every service resolves each name in
    ``hosts`` to 127.0.0.1, as it resolves the services' names (``"judge"``
    for an upstream that a pod port relays).
    """

    network: PodNetwork = "none"
    upstreams: dict[str, str] = field(default_factory=dict)
    upstream_ports: dict[str, int] = field(default_factory=dict)
    labels: dict[str, str] = field(default_factory=dict)
    users: PodUsers = "single"
    exposes: list[int] = field(default_factory=list)
    hosts: list[str] = field(default_factory=list)


@runtime_checkable
class Pod(Protocol):
    @property
    def id(self) -> str: ...

    @property
    def routes(self) -> Mapping[str, str]: ...  # {"gateway": "http://127.0.0.1:18080"}

    @property
    def services(self) -> Mapping[str, Sandbox]: ...

    async def start_service(
        self, spec: ServiceSpec, wait: Literal["started", "healthy"] = "started"
    ) -> Sandbox: ...

    async def health(self, name: str) -> ServiceHealth: ...

    async def logs(self, name: str) -> str: ...

    async def set_network(self, mode: PodNetwork) -> None: ...

    async def stop(self) -> None: ...


@runtime_checkable
class PodProvider(Protocol):
    """A provider with the ``pods`` capability."""

    name: str
    capabilities: frozenset[str]

    async def start_pod(self, spec: PodSpec) -> Pod: ...


class SandboxError(RuntimeError):
    """The sandbox infrastructure failed (as opposed to the command in it)."""


class SandboxStartError(SandboxError):
    """A sandbox could not be started; nothing it created was left behind."""


class SandboxLostError(SandboxError):
    """The container behind a running sandbox died."""
