"""Enroot fuse-overlay layout and templates for standalone sandboxes and pod services.

fake_fuse models mount records and a separate writable tree; real FUSE copy-on-write and
enroot runtime behavior are verified by the integration tests.
"""

from __future__ import annotations

import asyncio
import dataclasses
import fcntl
import hashlib
import json
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from conftest import FakeEnroot, make_enroot_provider, namespaces_unavailable
from hpc_sandbox import (
    PodSpec,
    SandboxError,
    SandboxSpec,
    SandboxStartError,
    ServiceSpec,
)
from hpc_sandbox import overlay as overlay_module
from hpc_sandbox.enroot import ENROOT_TEMPLATE_DIR, ENVIRONMENT_FILE, EnrootService
from hpc_sandbox.overlay import OVERLAY_RECORD, OVERLAY_SNAPSHOT_FORMAT
from hpc_sandbox.templates import TEMPLATE_USERS

FAKE_FUSE = Path(__file__).with_name("fake_fuse.py")


@pytest.fixture(autouse=True)
def require_namespaces():
    if reason := namespaces_unavailable():
        pytest.skip(reason)


@pytest.fixture
def fake_enroot_fuse(
    tmp_path: Path, fake_enroot: FakeEnroot, monkeypatch: pytest.MonkeyPatch
) -> Path:
    bin_dir = tmp_path / "enroot-fuse-bin"
    bin_dir.mkdir(exist_ok=True)
    for tool in ("fuse-overlayfs", "fusermount3"):
        wrapper = bin_dir / tool
        wrapper.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{FAKE_FUSE}" "$0" "$@"\n')
        wrapper.chmod(0o755)
    monkeypatch.setenv("FAKE_FUSE_STATE", str(fake_enroot.state))
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    mounts = fake_enroot.state / "mounts"

    def mounted(path: Path) -> bool:
        return any(json.loads(p.read_text())["mountpoint"] == str(path) for p in mounts.glob("*"))

    monkeypatch.setattr(overlay_module, "_mounted", mounted)
    return fake_enroot.state


def fuse_calls(state: Path) -> list[list[str]]:
    path = state / "fuse-calls.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def tree_contents(root: Path) -> dict[str, tuple[str, ...]]:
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


def _template_lock_held(lower: Path) -> bool:
    descriptor = os.open(lower.parent / TEMPLATE_USERS, os.O_RDONLY | os.O_CLOEXEC)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False
    finally:
        os.close(descriptor)


async def test_enroot_fuse_overlay_sandboxes_share_one_template_and_unmount_on_stop(
    tmp_path, sqsh, fake_enroot, fake_enroot_fuse, monkeypatch
):
    provider = make_enroot_provider(tmp_path, rootfs_layout="fuse-overlay")
    original_mount = provider._mount_overlay
    original_trees: dict[Path, dict[str, tuple[str, ...]]] = {}

    async def mount(lower, session, **options):
        original_trees.setdefault(lower, tree_contents(lower))
        await original_mount(lower, session, **options)

    monkeypatch.setattr(provider, "_mount_overlay", mount)

    first = await provider.start(SandboxSpec(image=str(sqsh)))
    second = await provider.start(SandboxSpec(image=str(sqsh)))
    try:
        assert len(fake_enroot.calls("create")) == 1
        assert len(provider._overlay_templates) == 2
        (lower,) = original_trees
        assert lower.parent.parent == provider.scratch_root / ENROOT_TEMPLATE_DIR
        assert _template_lock_held(lower)

        mounts = [call for call in fuse_calls(fake_enroot_fuse) if call[0] == "fuse-overlayfs"]
        assert len(mounts) == 2
        options = [dict(item.split("=", 1) for item in call[2].split(",")) for call in mounts]
        assert options[0]["lowerdir"] == options[1]["lowerdir"] == str(lower)
        assert "allow_other" not in ",".join(mounts[0])

        assert (await first.exec("echo one > /app/hello.txt")).exit_code == 0
        assert (await second.exec("cat /app/hello.txt")).stdout == "hello\n"
        assert {p: tree_contents(p) for p in original_trees} == original_trees

        first_path = first.session_dir
        await first.stop()
        assert not first_path.exists()
        assert len(provider._overlay_templates) == 1
        assert _template_lock_held(lower)
    finally:
        await second.stop()

    assert provider._overlay_templates == {}
    assert not _template_lock_held(lower)
    unmounts = [call for call in fuse_calls(fake_enroot_fuse) if call[0] == "fusermount3"]
    assert len(unmounts) == 2
    assert {p: tree_contents(p) for p in original_trees} == original_trees


async def test_enroot_copy_layout_can_share_templates(tmp_path, sqsh, fake_enroot):
    provider = make_enroot_provider(tmp_path, rootfs_layout="copy", rootfs_templates=True)
    first = await provider.start(SandboxSpec(image=str(sqsh)))
    second = await provider.start(SandboxSpec(image=str(sqsh)))
    try:
        assert len(fake_enroot.calls("create")) == 1
        assert (await first.exec("echo copied > /app/hello.txt")).exit_code == 0
        assert (await second.exec("cat /app/hello.txt")).stdout == "hello\n"
    finally:
        await first.stop()
        await second.stop()


async def test_enroot_fuse_overlay_snapshot_and_restore(
    tmp_path, sqsh, fake_enroot, fake_enroot_fuse
):
    provider = make_enroot_provider(tmp_path, rootfs_layout="fuse-overlay")
    spec = SandboxSpec(image=str(sqsh))
    sandbox = await provider.start(spec)
    try:
        assert (await sandbox.exec("echo persisted > /tmp/from-tmp")).exit_code == 0
        # fake_fuse copies upper -> mountpoint on mount; write into upper directly to verify
        # snapshot copies upper and restores it over the template.
        upper = sandbox.session_dir / "overlay" / "upper"
        (upper / "app").mkdir(parents=True, exist_ok=True)
        (upper / "app" / "from-upper.txt").write_text("saved-in-upper\n")
        snapshot = await sandbox.snapshot()
        assert snapshot.metadata["format"] == OVERLAY_SNAPSHOT_FORMAT
        snap_dir = provider._snapshot_dir(snapshot)
        assert (snap_dir / "upper" / "app" / "from-upper.txt").is_file()
        assert (snap_dir / ENVIRONMENT_FILE).is_file()
        assert not (snap_dir / "rootfs").exists()
    finally:
        await sandbox.stop()

    copies = make_enroot_provider(tmp_path, rootfs_layout="copy")
    with pytest.raises(ValueError, match="restore it with rootfs_layout='fuse-overlay'"):
        await copies.restore(snapshot, spec)

    bogus = dataclasses.replace(
        snapshot,
        metadata={**snapshot.metadata, "lower": str(tmp_path / "elsewhere" / "rootfs")},
    )
    with pytest.raises(ValueError, match="not a template of this node"):
        await provider.restore(bogus, spec)

    restored = await provider.restore(snapshot, spec)
    try:
        assert (await restored.exec("cat /app/from-upper.txt")).stdout == "saved-in-upper\n"
        assert (await restored.exec("cat /tmp/from-tmp")).stdout == "persisted\n"
        assert (await restored.exec("cat /app/hello.txt")).stdout == "hello\n"
    finally:
        await restored.stop()


@pytest.mark.parametrize("failure", ["mount", "prepare", "launch"])
async def test_enroot_standalone_start_failure_unmounts_and_releases_lease(
    tmp_path, sqsh, fake_enroot, fake_enroot_fuse, monkeypatch, failure
):
    provider = make_enroot_provider(tmp_path, rootfs_layout="fuse-overlay")
    mounted: list[Path] = []
    original_mount = provider._mount_overlay

    async def mount(lower, session, **options):
        mounted.append(session.path)
        await original_mount(lower, session, **options)

    monkeypatch.setattr(provider, "_mount_overlay", mount)
    if failure == "mount":
        monkeypatch.setenv("FAKE_FUSE_MOUNT_FAILS", "1")
    elif failure == "prepare":
        monkeypatch.setattr(
            provider.sandbox_type,
            "_prepare_rootfs",
            lambda self: (_ for _ in ()).throw(SandboxStartError("injected prepare failure")),
        )
    else:
        fake_enroot.set("start-fails", "1")

    with pytest.raises(SandboxStartError):
        await provider.start(SandboxSpec(image=str(sqsh)))

    assert provider._overlay_templates == {}
    assert all(not p.exists() for p in mounted)
    if failure != "mount":
        unmounts = [call for call in fuse_calls(fake_enroot_fuse) if call[0] == "fusermount3"]
        assert [call[-1] for call in unmounts] == [str(mounted[0] / "rootfs")]


async def test_enroot_pod_services_share_template_and_stop_independently(
    tmp_path, sqsh, fake_enroot, fake_enroot_fuse, monkeypatch
):
    provider = make_enroot_provider(tmp_path, rootfs_layout="fuse-overlay")
    original_mount = provider._mount_overlay
    original_trees: dict[Path, dict[str, tuple[str, ...]]] = {}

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
        first = await pod.start_service(ServiceSpec("first", SandboxSpec(image=str(sqsh))))
        second = await pod.start_service(
            ServiceSpec("second", SandboxSpec(image=str(sqsh)), run_as="caller")
        )
        assert isinstance(first, EnrootService) and isinstance(second, EnrootService)
        paths = [first.session_dir, second.session_dir]
        assert len(fake_enroot.calls("create")) == 1
        assert len(provider._overlay_templates) == 2

        mounts = [call for call in fuse_calls(fake_enroot_fuse) if call[0] == "fuse-overlayfs"]
        assert len(mounts) == 2
        options = [dict(item.split("=", 1) for item in call[2].split(",")) for call in mounts]
        assert options[0]["lowerdir"] == options[1]["lowerdir"]
        for path, call, opts in zip(paths, mounts, options, strict=True):
            assert opts["upperdir"] == str(path / "overlay/upper")
            assert opts["workdir"] == str(path / "overlay/work")
            assert call[-1] == str(path / "rootfs")
            assert "allow_other" not in ",".join(call)

        assert (await first.exec("echo changed > /app/hello.txt")).exit_code == 0
        assert (await second.exec("cat /app/hello.txt")).stdout == "hello\n"
        assert (await second.exec("echo second > /app/second.txt")).exit_code == 0
        assert (await first.exec("test ! -e /app/second.txt")).exit_code == 0
        assert {p: tree_contents(p) for p in original_trees} == original_trees

        await first.stop()
        assert not paths[0].exists() and paths[1].exists()
        assert set(provider._overlay_templates) == {paths[1]}
        assert [call for call in fuse_calls(fake_enroot_fuse) if call[0] == "fusermount3"] == [
            ["fusermount3", "-u", str(paths[0] / "rootfs")]
        ]
        assert (await second.exec("cat /app/second.txt")).stdout == "second\n"
    finally:
        await pod.stop()

    assert pod.path is None and not pod_path.exists()
    assert provider._overlay_templates == {}
    assert {p: tree_contents(p) for p in original_trees} == original_trees
    assert [call[-1] for call in fuse_calls(fake_enroot_fuse) if call[0] == "fusermount3"] == [
        str(path / "rootfs") for path in paths
    ]


@pytest.mark.parametrize("failure", ["mount", "prepare", "launch"])
async def test_enroot_pod_service_start_failure_unmounts_before_discard(
    tmp_path, sqsh, fake_enroot, fake_enroot_fuse, monkeypatch, failure
):
    provider = make_enroot_provider(tmp_path, rootfs_layout="fuse-overlay")
    pod = await provider.start_pod(PodSpec())
    mounted: list[Path] = []
    original_mount = provider._mount_overlay

    async def mount(lower, session, **options):
        mounted.append(session.path)
        await original_mount(lower, session, **options)

    monkeypatch.setattr(provider, "_mount_overlay", mount)
    if failure == "mount":
        monkeypatch.setenv("FAKE_FUSE_MOUNT_FAILS", "1")
    elif failure == "prepare":
        monkeypatch.setattr(
            EnrootService,
            "_prepare_rootfs",
            lambda self: (_ for _ in ()).throw(SandboxStartError("injected prepare failure")),
        )
    else:
        fake_enroot.set("start-fails", "1")

    try:
        with pytest.raises(SandboxStartError):
            await pod.start_service(ServiceSpec("broken", SandboxSpec(image=str(sqsh))))
        assert provider._overlay_templates == {}
        assert all(not p.exists() for p in mounted)
        if failure != "mount":
            unmounts = [call for call in fuse_calls(fake_enroot_fuse) if call[0] == "fusermount3"]
            assert [call[-1] for call in unmounts] == [str(mounted[0] / "rootfs")]
    finally:
        await pod.stop()


async def test_enroot_failed_pod_service_unmount_retains_session_and_retries_on_pod_stop(
    tmp_path, sqsh, fake_enroot, fake_enroot_fuse, monkeypatch
):
    provider = make_enroot_provider(tmp_path, rootfs_layout="fuse-overlay")
    pod = await provider.start_pod(PodSpec())
    fail_once = True
    original_unmount = provider._unmount_overlay

    async def flaky_unmount(path: Path) -> bool:
        nonlocal fail_once
        if fail_once:
            fail_once = False
            raise SandboxError("busy mount")
        return await original_unmount(path)

    monkeypatch.setattr(provider, "_unmount_overlay", flaky_unmount)
    service = await pod.start_service(ServiceSpec("svc", SandboxSpec(image=str(sqsh))))
    service_path = service.session_dir
    with pytest.raises(SandboxError, match="busy mount"):
        await service.stop()
    assert service_path.exists()
    assert (service_path / OVERLAY_RECORD).is_file()
    assert service_path in provider._overlay_templates

    await pod.stop()
    assert not service_path.exists()
    assert provider._overlay_templates == {}


CRASH_ENROOT_POD = """
import asyncio, json, os, signal, sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])
from hpc_sandbox import EnrootProvider, PodSpec, SandboxSpec, ServiceSpec


async def main():
    provider = EnrootProvider(
        scratch_root=sys.argv[2],
        image_cache=sys.argv[3],
        stage_images=False,
        rootfs_layout="fuse-overlay",
    )
    pod = await provider.start_pod(PodSpec())
    first = await pod.start_service(ServiceSpec("first", SandboxSpec(image=sys.argv[4])))
    second = await pod.start_service(
        ServiceSpec("second", SandboxSpec(image=sys.argv[4]), run_as="caller")
    )
    print(
        json.dumps({"pod": pod.id, "paths": [str(first.session_dir), str(second.session_dir)]}),
        flush=True,
    )
    os.kill(os.getpid(), signal.SIGKILL)


asyncio.run(main())
"""


@pytest.mark.parametrize("unmount_fails", [False, True])
async def test_enroot_janitor_unmounts_crashed_owner_overlay_pod(
    tmp_path, sqsh, fake_enroot, fake_enroot_fuse, monkeypatch, unmount_fails
):
    provider = make_enroot_provider(tmp_path, rootfs_layout="fuse-overlay")
    result = await asyncio.to_thread(
        subprocess.run,
        [
            sys.executable,
            "-c",
            CRASH_ENROOT_POD,
            str(Path(__file__).resolve().parents[1] / "src"),
            str(provider.scratch_root),
            str(tmp_path / "cache"),
            str(sqsh),
        ],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == -signal.SIGKILL, result.stderr
    output = json.loads(result.stdout)
    paths = [Path(p) for p in output["paths"]]
    assert all(overlay_module._mounted(p / "rootfs") for p in paths)

    if unmount_fails:
        with monkeypatch.context() as patch:

            async def fail(path):
                raise SandboxError("injected reap unmount failure")

            patch.setattr(overlay_module, "unmount_overlay", fail)
            report = await provider.reap()
            assert report.errors and output["pod"] not in report.removed
            assert all(p.exists() for p in paths)

    report = await provider.reap()
    assert not report.errors
    assert output["pod"] in report.removed
    assert all(not p.exists() for p in paths)
    assert all(not overlay_module._mounted(p / "rootfs") for p in paths)
