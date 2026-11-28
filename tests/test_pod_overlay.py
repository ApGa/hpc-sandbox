"""Pod overlay wiring and teardown on the fake runtimes, with real namespace lifetimes.

fake_fuse models mount records and a separate writable tree; actual FUSE copy-on-write and
namespace visibility require the separate runtime integration tests.
"""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from conftest import make_provider, namespaces_unavailable
from hpc_sandbox import (
    HealthCheck,
    PodSpec,
    SandboxError,
    SandboxSpec,
    SandboxStartError,
    ServiceSpec,
)
from hpc_sandbox import overlay as overlay_module
from hpc_sandbox import singularity as singularity_module
from hpc_sandbox.pods import PodService
from hpc_sandbox.singularity import OVERLAY_RECORD, SingularityService
from hpc_sandbox.templates import TEMPLATE_USERS
from test_fuse_overlay import fake_fuse as fake_fuse
from test_fuse_overlay import fuse_calls


@pytest.fixture(autouse=True)
def require_namespaces():
    if reason := namespaces_unavailable():
        pytest.skip(reason)


def tree_contents(root):
    return {
        str(path.relative_to(root)): (
            ("link", os.readlink(path))
            if path.is_symlink()
            else ("directory",)
            if path.is_dir()
            else ("file", hashlib.sha256(path.read_bytes()).hexdigest())
        )
        for path in root.rglob("*")
    }


async def test_two_services_share_only_the_lower_and_stop_independently(
    tmp_path, sif, fake_runtime, fake_fuse, monkeypatch
):
    provider = make_provider(tmp_path, rootfs_layout="fuse-overlay")
    original_mount = provider._mount_overlay
    original_trees = {}

    async def mount(lower, session, **options):
        original_trees.setdefault(lower, tree_contents(lower))
        await original_mount(lower, session, **options)

    async def no_copy(*args, **kwargs):
        pytest.fail("a pod overlay must not copy the full lower into each service")

    monkeypatch.setattr(provider, "_mount_overlay", mount)
    monkeypatch.setattr(provider, "copy_tree", no_copy)
    pod = await provider.start_pod(PodSpec())
    pod_path = pod.path
    try:
        first = await pod.start_service(ServiceSpec("first", SandboxSpec(image=str(sif))))
        second = await pod.start_service(
            ServiceSpec("second", SandboxSpec(image=str(sif)), run_as="caller")
        )
        paths = [first.session_dir, second.session_dir]
        assert len(provider._overlay_templates) == 2
        mounts = [call for call in fuse_calls(fake_fuse) if call[0] == "fuse-overlayfs"]
        assert len(mounts) == 2
        options = [dict(item.split("=", 1) for item in call[2].split(",")) for call in mounts]
        assert options[0]["lowerdir"] == options[1]["lowerdir"]
        for path, call, opts in zip(paths, mounts, options, strict=True):
            assert opts["upperdir"] == str(path / "overlay/upper")
            assert opts["workdir"] == str(path / "overlay/work")
            assert call[-1] == str(path / "rootfs")
            assert "allow_other" not in ",".join(call)
        assert len(fake_runtime.calls("build")) == 1
        assert (await first.exec("echo changed > /app/hello.txt")).exit_code == 0
        assert (await second.exec("cat /app/hello.txt")).stdout == "hello\n"
        assert (await second.exec("echo second > /app/second.txt")).exit_code == 0
        assert (await first.exec("test ! -e /app/second.txt")).exit_code == 0
        assert {path: tree_contents(path) for path in original_trees} == original_trees

        await first.stop()
        assert not paths[0].exists() and paths[1].exists()
        assert set(provider._overlay_templates) == {paths[1]}
        assert [call for call in fuse_calls(fake_fuse) if call[0] == "fusermount3"] == [
            ["fusermount3", "-u", str(paths[0] / "rootfs")]
        ]
        assert (await second.exec("cat /app/second.txt")).stdout == "second\n"
    finally:
        await pod.stop()
    assert pod.path is None and not pod_path.exists()
    assert provider._overlay_templates == {}
    assert {path: tree_contents(path) for path in original_trees} == original_trees
    assert [call[-1] for call in fuse_calls(fake_fuse) if call[0] == "fusermount3"] == [
        str(path / "rootfs") for path in paths
    ]


@pytest.mark.parametrize("failure", ["mount", "prepare", "launch"])
async def test_service_start_failure_unmounts_before_discard(
    tmp_path, sif, fake_runtime, fake_fuse, monkeypatch, failure
):
    provider = make_provider(tmp_path, rootfs_layout="fuse-overlay")
    pod = await provider.start_pod(PodSpec())
    mounted = []
    original_mount = provider._mount_overlay

    async def mount(lower, session, **options):
        mounted.append(session.path)
        await original_mount(lower, session, **options)

    def prepare(self):
        raise SandboxStartError("injected prepare failure")

    async def launch(self):
        raise SandboxStartError("injected launch failure")

    original_discard = PodService._discard

    async def discard(self, session):
        assert not singularity_module._mounted(session.rootfs)
        assert session.path not in provider._overlay_templates
        await original_discard(self, session)

    monkeypatch.setattr(provider, "_mount_overlay", mount)
    monkeypatch.setattr(PodService, "_discard", discard)
    if failure == "mount":
        monkeypatch.setenv("FAKE_FUSE_MOUNT_FAILS", "1")
    elif failure == "prepare":
        monkeypatch.setattr(SingularityService, "_prepare_service_rootfs", prepare)
    else:
        monkeypatch.setattr(SingularityService, "_start_container", launch)
    try:
        with pytest.raises(SandboxStartError, match="could not mount|injected"):
            await pod.start_service(ServiceSpec("broken", SandboxSpec(image=str(sif))))
        assert len(mounted) == 1 and not mounted[0].exists()
        assert not pod.services and not provider._overlay_templates
        unmounts = [call for call in fuse_calls(fake_fuse) if call[0] == "fusermount3"]
        assert unmounts == (
            [] if failure == "mount" else [["fusermount3", "-u", str(mounted[0] / "rootfs")]]
        )
    finally:
        await pod.stop()


@pytest.mark.parametrize("scope", ["service", "pod"])
@pytest.mark.parametrize("failure", ["stop", "unmount"])
async def test_failed_teardown_preserves_service_and_mount_for_retry(
    tmp_path, sif, fake_fuse, monkeypatch, scope, failure
):
    provider = make_provider(tmp_path, rootfs_layout="fuse-overlay")
    pod = await provider.start_pod(PodSpec())
    service = await pod.start_service(ServiceSpec("main", SandboxSpec(image=str(sif))))
    path = service.session_dir
    stop = service.stop if scope == "service" else pod.stop
    try:
        with monkeypatch.context() as patch:
            if failure == "stop":

                async def fail(self, session):
                    raise SandboxError("injected container stop failure")

                patch.setattr(PodService, "_stop_container", fail)
            else:

                async def fail(path):
                    raise SandboxError("injected overlay unmount failure")

                patch.setattr(overlay_module, "unmount_overlay", fail)
            with pytest.raises(SandboxError, match="injected"):
                await stop()
            assert pod.path.exists() and path.exists()
            assert (path / OVERLAY_RECORD).is_file()
            assert singularity_module._mounted(path / "rootfs")
            assert path in provider._overlay_templates
            assert service._session is not None
            assert not [call for call in fuse_calls(fake_fuse) if call[0] == "fusermount3"]
        # A subsequent stop retries cleanup instead of losing the mounted session on failure.
        await stop()
        assert not path.exists()
        assert not provider._overlay_templates
        assert not singularity_module._mounted(path / "rootfs")
    finally:
        await pod.stop()


async def test_failed_start_cleanup_cannot_leave_a_mount_under_a_deleted_pod(
    tmp_path, sif, fake_fuse, monkeypatch
):
    provider = make_provider(tmp_path, rootfs_layout="fuse-overlay")
    pod = await provider.start_pod(PodSpec())
    attempted = []

    def prepare(self):
        attempted.append(self)
        raise SandboxStartError("injected prepare failure")

    async def fail(path):
        raise SandboxError("injected startup unmount failure")

    try:
        with monkeypatch.context() as patch:
            patch.setattr(SingularityService, "_prepare_service_rootfs", prepare)
            patch.setattr(overlay_module, "unmount_overlay", fail)
            with pytest.raises(SandboxStartError, match="cleanup failed"):
                await pod.start_service(ServiceSpec("broken", SandboxSpec(image=str(sif))))
            (service,) = attempted
            path = service.session_dir
            assert path.exists() and singularity_module._mounted(path / "rootfs")
            with pytest.raises(SandboxError, match="unmount"):
                await pod.stop()
            assert pod.path.exists() and path.exists()
            assert path in provider._overlay_templates
            assert singularity_module._mounted(path / "rootfs")
    finally:
        for service in attempted:
            await service.stop()
        await pod.stop()


async def test_failed_healthcheck_cleanup_keeps_name_and_template_lease_until_pod_stop(
    tmp_path, sif, fake_fuse, monkeypatch
):
    provider = make_provider(tmp_path, rootfs_layout="fuse-overlay")
    pod = await provider.start_pod(PodSpec())
    pod_path = pod.path
    spec = ServiceSpec(
        "unhealthy",
        SandboxSpec(image=str(sif)),
        command=["sleep", "600"],
        healthcheck=HealthCheck("exit 1", interval_s=0.1, retries=1),
    )

    async def fail(path):
        raise SandboxError("injected healthcheck cleanup unmount failure")

    lease_probe = None
    try:
        with monkeypatch.context() as patch:
            patch.setattr(overlay_module, "unmount_overlay", fail)
            with pytest.raises(SandboxError, match="healthcheck cleanup unmount failure"):
                await pod.start_service(spec, wait="healthy")
            assert set(pod.services) == {spec.name}
            service = pod.services[spec.name]
            path = service.session_dir
            lower = Path(json.loads((path / OVERLAY_RECORD).read_text())["lower"])
            lease_probe = os.open(lower.parent / TEMPLATE_USERS, os.O_RDONLY | os.O_CLOEXEC)
            with pytest.raises(BlockingIOError):
                fcntl.flock(lease_probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
            assert path in provider._overlay_templates
            assert singularity_module._mounted(path / "rootfs")
            with pytest.raises(ValueError, match="already has a service named"):
                await pod.start_service(ServiceSpec(spec.name, SandboxSpec(image=str(sif))))
            with pytest.raises(SandboxError, match="unmount failure"):
                await pod.stop()
            assert pod.path == pod_path and path.exists()
            assert set(pod.services) == {spec.name}
            with pytest.raises(BlockingIOError):
                fcntl.flock(lease_probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
        await pod.stop()
        assert pod.path is None and not pod_path.exists()
        assert not provider._overlay_templates
        assert not singularity_module._mounted(path / "rootfs")
        # Probe the actual lock, not just the provider's bookkeeping.
        fcntl.flock(lease_probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(lease_probe, fcntl.LOCK_UN)
    finally:
        if lease_probe is not None:
            os.close(lease_probe)
        await pod.stop()


async def test_subordinate_users_are_rejected_before_image_or_mount(
    tmp_path, sif, fake_runtime, fake_fuse, fake_subids
):
    provider = make_provider(tmp_path, rootfs_layout="fuse-overlay")
    pod = await provider.start_pod(PodSpec(users="subids"))
    try:
        with pytest.raises(ValueError, match="run_as='subids'.*rootfs_layout='copy'"):
            await pod.start_service(
                ServiceSpec("sub", SandboxSpec(image=str(sif)), run_as="subids")
            )
        assert not pod.services
        assert not fake_runtime.calls("build")
        assert fuse_calls(fake_fuse) == []
        assert not provider._overlay_templates
    finally:
        await pod.stop()


CRASH = """\
import asyncio, json, os, signal, sys
sys.path.insert(0, sys.argv[1])
from hpc_sandbox import PodSpec, SandboxSpec, ServiceSpec, SingularityProvider

async def main():
    _, scratch, cache, image = sys.argv[1:]
    provider = SingularityProvider(scratch_root=scratch, image_cache=cache,
        stage_images=False, rootfs_layout='fuse-overlay')
    pod = await provider.start_pod(PodSpec())
    paths = []
    for name, run_as in [('main', 'root'), ('sidecar', 'caller')]:
        service = await pod.start_service(ServiceSpec(name, SandboxSpec(image=image),
            run_as=run_as))
        paths.append(str(service.session_dir))
    print(json.dumps({'pod': pod.id, 'paths': paths}), flush=True)
    os.kill(os.getpid(), signal.SIGKILL)

asyncio.run(main())
"""


@pytest.mark.parametrize("unmount_fails", [False, True])
async def test_reap_unmounts_crashed_owner_services_before_deleting_the_pod(
    tmp_path, sif, fake_fuse, monkeypatch, unmount_fails
):
    provider = make_provider(tmp_path, rootfs_layout="fuse-overlay")
    result = await asyncio.to_thread(
        subprocess.run,
        [
            sys.executable,
            "-c",
            CRASH,
            str(Path(__file__).resolve().parents[1] / "src"),
            str(provider.scratch_root),
            str(tmp_path / "cache"),
            str(sif),
        ],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == -signal.SIGKILL, result.stderr
    output = json.loads(result.stdout)
    paths = [Path(path) for path in output["paths"]]
    assert all(singularity_module._mounted(path / "rootfs") for path in paths)
    if unmount_fails:
        with monkeypatch.context() as patch:

            async def fail(path):
                raise SandboxError("injected reap unmount failure")

            patch.setattr(overlay_module, "unmount_overlay", fail)
            report = await provider.reap()
            assert report.errors and output["pod"] not in report.removed
            assert all(path.exists() for path in paths)
            assert all(singularity_module._mounted(path / "rootfs") for path in paths)
    report = await provider.reap()
    assert output["pod"] in report.removed and not report.errors
    assert not (provider.pod_root / output["pod"]).exists()
    assert all(not singularity_module._mounted(path / "rootfs") for path in paths)
    assert sorted(call[-1] for call in fuse_calls(fake_fuse) if call[0] == "fusermount3") == sorted(
        str(path / "rootfs") for path in paths
    )
