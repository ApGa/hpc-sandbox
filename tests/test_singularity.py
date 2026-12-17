from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import signal
import stat
import subprocess
from pathlib import Path

import pytest

from conftest import make_provider
from hpc_sandbox import (
    Mount,
    Sandbox,
    SandboxError,
    SandboxLostError,
    SandboxProvider,
    SandboxSpec,
    SandboxStartError,
    SingularityProvider,
)
from hpc_sandbox.procfs import owned_live_start_time
from hpc_sandbox.singularity import RESTORE_OWNER_SCRIPT

PYTHON = "/usr/bin/python3"


def option_values(argv: list[str], flag: str) -> list[str]:
    return [argv[index + 1] for index, arg in enumerate(argv[:-1]) if arg == flag]


async def test_provider_and_sandbox_satisfy_the_protocols(provider, sif):
    assert isinstance(provider, SandboxProvider)
    assert provider.name == "singularity"
    assert provider.capabilities == {"snapshot", "isolation", "pods"}
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    assert isinstance(sandbox, Sandbox)


async def test_start_uses_rootless_writable_instance_flags(provider, sif, fake_runtime):
    sandbox = await provider.start(SandboxSpec(image=str(sif), labels={"rollout_id": "r1"}))
    assert re.fullmatch(r"hpcsb-[0-9a-f]{32}", sandbox.id)
    (start,) = fake_runtime.calls("instance", "start")
    for flag in ("--cleanenv", "--containall", "--no-home", "--no-eval", "--writable"):
        assert flag in start
    assert "--writable-tmpfs" not in start and "--fakeroot" not in start
    assert option_values(start, "--no-mount") == ["home,cwd,bind-paths"]
    session = sandbox.session_dir
    assert session is not None and session.parent == provider.session_root
    assert stat.S_IMODE(session.stat().st_mode) == 0o700
    binds = option_values(start, "--bind")
    assert f"{session}/tmp:/tmp:rw" in binds and f"{session}/var-tmp:/var/tmp:rw" in binds
    assert option_values(start, "--pid-file") == [str(session / "instance.pid")]
    assert start[-2:] == [str(session / "rootfs"), sandbox.id]
    owner = json.loads((session / "owner.json").read_text())
    assert owner["labels"] == {"rollout_id": "r1"}
    assert owner["instance_pid"] == fake_runtime.instance_pid(sandbox.id)
    assert owner["owner_pid"] == os.getpid()
    startscript = session / "rootfs" / ".singularity.d" / "startscript"
    assert "sleep" in startscript.read_text() and os.access(startscript, os.X_OK)
    cache = session / "rootfs" / "private-cache"
    assert stat.S_IMODE(cache.stat().st_mode) & 0o700 == 0o700


async def test_exec_passes_env_verbatim_cwd_and_stdin(provider, sif):
    value = "two words; $(echo injected) 'quoted' \"double\""
    sandbox = await provider.start(SandboxSpec(image=str(sif), env={"GREETING": value}))
    result = await sandbox.exec('printf "%s\\n" "$GREETING"; cat hello.txt; pwd')
    assert result.exit_code == 0, result.stderr
    lines = result.stdout.splitlines()
    assert lines[0] == value
    assert lines[1] == "hello"
    assert lines[2].endswith("/rootfs/app")
    result = await sandbox.exec(["cat"], stdin=b"from stdin")
    assert (result.exit_code, result.stdout) == (0, "from stdin")
    result = await sandbox.exec("echo $EXTRA; exit 3", env={"EXTRA": "x"})
    assert (result.exit_code, result.stdout) == (3, "x\n")


async def test_exec_timeout_kills_the_command_and_keeps_the_sandbox(provider, sif):
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    result = await sandbox.exec("echo started; sleep 30", timeout_s=0.5)
    assert result.timed_out and result.exit_code == 124
    assert result.stdout == "started\n"
    assert "timed out after 0.5 s" in result.stderr
    assert (await sandbox.exec("echo alive")).stdout == "alive\n"


async def test_cancelled_exec_kills_its_process_tree(provider, sif, tmp_path):
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    pid_file = tmp_path / "sleep.pid"
    task = asyncio.create_task(sandbox.exec(f"sleep 30 & echo $! > {pid_file}; wait"))
    while not pid_file.exists() or not pid_file.read_text().strip():
        await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0.2)
    assert owned_live_start_time(int(pid_file.read_text())) is None
    assert (await sandbox.exec("echo alive")).stdout == "alive\n"


async def test_upload_and_download_files_and_directories(provider, sif, tmp_path):
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    source = tmp_path / "in.txt"
    source.write_text("payload\n")
    await sandbox.upload(source, "/app/data/in.txt")
    assert (await sandbox.exec("cat data/in.txt")).stdout == "payload\n"

    tree = tmp_path / "tree"
    (tree / "nested").mkdir(parents=True)
    (tree / "nested" / "a.txt").write_text("a\n")
    (tree / ".hidden").write_text("h\n")
    (tree / "link").symlink_to("nested/a.txt")
    await sandbox.upload(tree, "/app/tree")
    back = tmp_path / "back"
    await sandbox.download("/app/tree", back)
    assert (back / "nested" / "a.txt").read_text() == "a\n"
    assert (back / ".hidden").read_text() == "h\n"
    assert os.readlink(back / "link") == "nested/a.txt"

    await sandbox.download("/app/hello.txt", tmp_path / "out" / "hello.txt")
    assert (tmp_path / "out" / "hello.txt").read_text() == "hello\n"
    with pytest.raises(FileNotFoundError):
        await sandbox.download("/app/missing.txt", tmp_path / "missing.txt")
    with pytest.raises(FileNotFoundError):
        await sandbox.upload(tmp_path / "absent", "/app/absent")
    assert not any((sandbox.session_dir / "tmp" / ".hpc-sandbox-transfer").iterdir())


async def test_snapshot_and_restore_copy_files(provider, sif):
    spec = SandboxSpec(image=str(sif), labels={"rollout_id": "r1"})
    sandbox = await provider.start(spec)
    await sandbox.exec("echo v1 > state.txt")
    # The fake maps only path arguments: in a shell command, /tmp would be the host's. So the
    # sandbox's private /tmp is written and read from the host.
    (sandbox.session_dir / "tmp" / "note").write_text("scratch\n")
    snapshot = await sandbox.snapshot()
    await sandbox.exec("echo v2 > state.txt")
    assert snapshot.provider == "singularity" and snapshot.image == str(sif)
    assert Path(snapshot.path, "snapshot.json").exists()

    restored = await provider.restore(snapshot, spec)
    assert restored.id != sandbox.id
    assert (await restored.exec("cat state.txt")).stdout == "v1\n"
    assert (restored.session_dir / "tmp" / "note").read_text() == "scratch\n"
    assert (await sandbox.exec("cat state.txt")).stdout == "v2\n"

    with pytest.raises(ValueError, match="not"):
        await provider.restore(snapshot, SandboxSpec(image="docker://other:1"))
    await provider.delete_snapshot(snapshot)
    assert not Path(snapshot.path).exists()


async def test_stop_is_idempotent_and_removes_the_session(provider, sif, fake_runtime):
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    pid = fake_runtime.instance_pid(sandbox.id)
    session = sandbox.session_dir
    await asyncio.gather(sandbox.stop(), sandbox.stop())
    await sandbox.stop()
    assert owned_live_start_time(pid) is None
    assert session is not None and not session.exists()
    assert sandbox not in provider.sandboxes
    with pytest.raises(SandboxError, match="not running"):
        await sandbox.exec("true")
    assert len(fake_runtime.calls("instance", "stop")) == 1


async def test_a_dead_instance_is_reported_as_lost(provider, sif, fake_runtime):
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    os.kill(fake_runtime.instance_pid(sandbox.id), signal.SIGKILL)
    await asyncio.sleep(0.2)
    with pytest.raises(SandboxLostError):
        await sandbox.exec("true")
    with pytest.raises(SandboxLostError):
        await sandbox.exec("true")
    await sandbox.stop()
    assert not provider.session_root.joinpath(sandbox.id).exists()


async def test_failed_start_leaves_nothing_behind(provider, sif, monkeypatch):
    monkeypatch.setenv("FAKE_SINGULARITY_INSTANCE_EXITS", "1")
    with pytest.raises(SandboxStartError, match="exited right after starting"):
        await provider.start(SandboxSpec(image=str(sif)))
    assert not any(provider.session_root.glob("hpcsb-*"))
    assert not provider.sandboxes


async def test_spec_validation(provider, sif, tmp_path):
    with pytest.raises(ValueError, match="allow_network_none"):
        await provider.start(SandboxSpec(image=str(sif), network="none"))
    with pytest.raises(ValueError, match="reserved"):
        await provider.start(SandboxSpec(image=str(sif), mounts=[Mount(str(tmp_path), "/tmp/x")]))
    for target in ("//tmp/x", "//opt/x"):  # Linux reads '//tmp' as '/tmp'; PurePosixPath does not
        with pytest.raises(ValueError, match="invalid mount target"):
            await provider.start(SandboxSpec(image=str(sif), mounts=[Mount(str(tmp_path), target)]))
    with pytest.raises(ValueError, match="does not exist"):
        await provider.start(SandboxSpec(image=str(sif), mounts=[Mount("/nonexistent", "/data")]))
    with pytest.raises(ValueError, match="environment variable name"):
        await provider.start(SandboxSpec(image=str(sif), env={"BAD-NAME": "x"}))
    with pytest.raises(ValueError, match="absolute"):
        await provider.start(SandboxSpec(image=str(sif), workdir="app"))


async def test_mounts_are_bound_with_targets_created(provider, sif, tmp_path, fake_runtime):
    data = tmp_path / "data"
    data.mkdir()
    (data / "input.txt").write_text("mounted\n")
    sandbox = await provider.start(
        SandboxSpec(image=str(sif), mounts=[Mount(str(data), "/mnt/data", read_only=True)])
    )
    (start,) = fake_runtime.calls("instance", "start")
    assert f"{data}:/mnt/data:ro" in option_values(start, "--bind")
    assert (sandbox.session_dir / "rootfs" / "mnt" / "data").is_dir()
    assert (await sandbox.exec(["cat", "/mnt/data/input.txt"])).stdout == "mounted\n"


async def test_optional_runtime_flags(tmp_path, sif, fake_runtime):
    provider = make_provider(tmp_path, allow_network_none=True, gpu="nv", cgroup_limits=True)
    assert provider.capabilities == {"snapshot", "isolation", "network_none", "gpu", "pods"}
    sandbox = await provider.start(
        SandboxSpec(image=str(sif), network="none", cpus=2, memory_mb=512)
    )
    try:
        (start,) = fake_runtime.calls("instance", "start")
        assert start[start.index("--net") : start.index("--net") + 3] == [
            "--net",
            "--network",
            "none",
        ]
        assert "--nv" in start
        assert option_values(start, "--cpus") == ["2"]
        assert option_values(start, "--memory") == [str(512 * 1024 * 1024)]
        assert not any(b.endswith(":/etc/resolv.conf:ro") for b in option_values(start, "--bind"))
    finally:
        await sandbox.stop()


@pytest.mark.skipif(not Path(PYTHON).exists(), reason=f"needs {PYTHON}")
async def test_memory_watchdog_kills_the_largest_process(provider, sif):
    sandbox = await provider.start(SandboxSpec(image=str(sif), memory_mb=100))
    hog = "import time; data = bytearray(300 * 1024 * 1024); time.sleep(30)"
    result = await sandbox.exec([PYTHON, "-c", hog], timeout_s=20)
    assert result.exit_code == 137
    assert "memory limit exceeded" in result.stderr
    kill = sandbox.memory_kills[0]
    # The sandbox's total crossed the limit; the hog, killed, was most of it.
    assert kill.total_bytes > kill.limit_bytes == 100 * 1024 * 1024
    assert kill.pss_bytes > kill.total_bytes // 2
    assert (await sandbox.exec("echo survived")).stdout == "survived\n"


async def test_reap_stops_only_matching_sandboxes(provider, sif):
    first = await provider.start(SandboxSpec(image=str(sif), labels={"rollout_id": "a"}))
    second = await provider.start(SandboxSpec(image=str(sif), labels={"rollout_id": "b"}))
    report = await provider.reap({"rollout_id": "a"})
    assert report.stopped == [first.id] and not report.errors
    assert provider.sandboxes == {second}
    assert (await second.exec("echo b")).stdout == "b\n"


async def test_images_are_resolved_and_pulled_once(provider, fake_runtime):
    spec = SandboxSpec(image="docker://example/task:1")
    first = await provider.start(spec)
    second = await provider.start(spec)
    assert len(fake_runtime.calls("pull")) == 1
    assert first.id != second.id


def test_provider_defaults_follow_the_pbs_job(monkeypatch, tmp_path, fake_runtime):
    monkeypatch.setenv("PBS_LOCALDIR", str(tmp_path / "local"))
    assert SingularityProvider().scratch_root == tmp_path / "local" / "hpc-sandbox"
    monkeypatch.delenv("PBS_LOCALDIR")
    monkeypatch.setenv("TMPDIR", str(tmp_path / "tmpdir"))
    assert SingularityProvider().scratch_root == tmp_path / "tmpdir" / f"hpc-sandbox-{os.getuid()}"


async def test_runtime_environment_drops_implicit_binds(provider, monkeypatch):
    monkeypatch.setenv("SINGULARITY_BIND", "/shared")
    monkeypatch.setenv("APPTAINERENV_SECRET", "x")
    monkeypatch.setenv("SINGULARITY_CONFIGDIR", "/elsewhere")
    env = provider.runtime.environment()
    assert "SINGULARITY_BIND" not in env and "APPTAINERENV_SECRET" not in env
    assert "SINGULARITY_CONFIGDIR" not in env
    assert env["SINGULARITY_TMPDIR"] == str(provider.scratch_root / "runtime-tmp")
    assert env["APPTAINER_CACHEDIR"] == str(provider.scratch_root / "runtime-cache")


async def test_stopping_the_sandbox_fails_commands_still_running(provider, sif):
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    task = asyncio.create_task(sandbox.exec("sleep 30"))
    await asyncio.sleep(0.5)
    await sandbox.stop()
    with pytest.raises(SandboxError, match="stopped while the command ran"):
        await task


def test_keepalive_startscript_stops_with_its_sleep_child(tmp_path):
    # `instance stop` signals the instance and waits up to its grace for every process to
    # exit. A sleep left behind by the trap held each stop for the full 10 s grace, under
    # the node-wide control lock that every sandbox start and stop takes.
    import subprocess
    import time

    from hpc_sandbox.singularity import KEEPALIVE_STARTSCRIPT

    script = tmp_path / "startscript"
    script.write_text(KEEPALIVE_STARTSCRIPT)
    shell = subprocess.Popen(["/bin/sh", str(script)])
    children = Path(f"/proc/{shell.pid}/task/{shell.pid}/children")
    deadline = time.monotonic() + 5
    while not children.read_text().split() and time.monotonic() < deadline:
        time.sleep(0.01)
    (sleep_pid,) = map(int, children.read_text().split())

    shell.send_signal(signal.SIGTERM)

    assert shell.wait(timeout=5) == 0
    deadline = time.monotonic() + 5
    while owned_live_start_time(sleep_pid) is not None and time.monotonic() < deadline:
        time.sleep(0.01)
    assert owned_live_start_time(sleep_pid) is None


async def test_async_with_stops_the_sandbox(provider, sif):
    async with await provider.start(SandboxSpec(image=str(sif))) as sandbox:
        assert (await sandbox.exec("echo inside")).stdout == "inside\n"
        session = sandbox.session_dir
    assert session is not None and not session.exists()
    assert sandbox not in provider.sandboxes
    with pytest.raises(RuntimeError, match="boom"):
        async with await provider.start(SandboxSpec(image=str(sif))) as failing:
            raise RuntimeError("boom")
    assert not failing.session_dir and not provider.sandboxes


async def test_sessions_record_their_provider_and_user(provider, sif):
    assert provider.session_root == provider.scratch_root / "sessions"
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    owner = json.loads((sandbox.session_dir / "owner.json").read_text())
    assert owner["provider"] == "singularity"
    assert (owner["remap_root"], owner["container_uid"]) == (False, os.getuid())


async def test_a_command_that_never_started_is_an_infrastructure_error(provider, sif, monkeypatch):
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    with monkeypatch.context() as patch:  # a runtime that never ran the prologue
        patch.setattr("hpc_sandbox.sandbox.prologue", lambda *_, **__: ["/bin/sh", "-c", "exit 3"])
        with pytest.raises(SandboxError, match=r"did not start \(exit 3\)"):
            await sandbox.exec("true")
    result = await sandbox.exec("echo err >&2")
    assert result.stderr == "err\n" and (await sandbox.exec("echo ok")).stdout == "ok\n"


async def test_squashfs_images_are_refused_before_anything_is_created(tmp_path, fake_runtime):
    provider = make_provider(tmp_path)
    squashfs = tmp_path / "task.sqsh"
    squashfs.write_bytes(b"hsqs")
    with pytest.raises(ValueError, match="squashfs"):
        await provider.start(SandboxSpec(image=str(squashfs)))
    assert not provider.scratch_root.exists()


async def test_nv_instances_see_every_gpu_unless_told_otherwise(
    tmp_path, sif, fake_runtime, monkeypatch
):
    monkeypatch.delenv("NVIDIA_VISIBLE_DEVICES", raising=False)
    provider = make_provider(tmp_path, gpu="nv")
    async with await provider.start(SandboxSpec(image=str(sif))):
        pass
    monkeypatch.setenv("NVIDIA_VISIBLE_DEVICES", "1")
    async with await provider.start(SandboxSpec(image=str(sif))):
        pass
    starts = fake_runtime.environments("instance", "start")
    assert [env["NVIDIA_VISIBLE_DEVICES"] for env in starts] == ["all", "1"]


def test_unknown_schemes_and_bare_squashfs_names_are_refused(tmp_path, fake_runtime):
    check = make_provider(tmp_path).images.format.check
    for reference in (
        "dockerd://image:1",
        "foo://image",
        "task.sqsh",
        "task.squashfs@sha256:" + "a" * 64,
    ):
        with pytest.raises(ValueError):
            check(reference)
    for reference in ("docker://alpine:3.20", "ubuntu:24.04", "oras://registry/x:1", "/x/task.sif"):
        check(reference)


def test_records_say_when_fakeroot_makes_commands_run_as_root(tmp_path, fake_runtime):
    from hpc_sandbox.singularity import SingularitySandbox

    for options in ({"extra_start_args": ["--fakeroot"]}, {"fakeroot": True}):
        provider = make_provider(tmp_path, **options)
        sandbox = SingularitySandbox(provider, SandboxSpec(image="x.sif"))
        assert sandbox._user() == {"remap_root": True, "container_uid": 0}


@pytest.mark.parametrize(
    "options",
    [
        {"fakeroot": True},
        {"extra_start_args": ["--fakeroot"]},
        {"fakeroot": True, "extra_start_args": ["-f"]},
    ],
)
async def test_a_fakeroot_sandbox_gives_back_what_other_users_left_once_it_stopped(
    tmp_path, sif, fake_runtime, options
):
    provider = make_provider(tmp_path, **options)
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    session = sandbox.session_dir
    assert session is not None
    (start,) = fake_runtime.calls("instance", "start")
    assert sum(arg in ("--fakeroot", "-f") for arg in start) == 1
    await sandbox.stop()
    calls = fake_runtime.calls()
    stop = next(index for index, call in enumerate(calls) if call[:2] == ["instance", "stop"])
    (restore,) = [index for index, call in enumerate(calls) if call[:2] == ["exec", "--fakeroot"]]
    assert restore > stop  # once nothing runs that could write more
    call = calls[restore]
    assert call[-4:] == [str(session / "rootfs"), "/bin/sh", "-c", RESTORE_OWNER_SCRIPT]
    assert option_values(call, "--bind") == [
        f"{session}/tmp:/tmp:rw",
        f"{session}/var-tmp:/var/tmp:rw",
    ]
    for flag in ("--cleanenv", "--containall", "--no-home", "--no-eval", "--writable"):
        assert flag in call
    assert option_values(call, "--no-mount") == ["home,cwd,bind-paths"]
    assert await provider.wait_for_deletions(30) and not session.exists()


async def test_a_sandbox_without_fakeroot_has_nothing_to_give_back(provider, sif, fake_runtime):
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    await sandbox.stop()
    assert not fake_runtime.calls("exec", "--fakeroot")


async def test_a_failed_give_back_is_logged_and_the_sandbox_still_stops(
    tmp_path, sif, fake_runtime, monkeypatch, caplog
):
    monkeypatch.setenv("FAKE_SINGULARITY_FAKEROOT_FAILS", "1")
    provider = make_provider(tmp_path, fakeroot=True)
    sandbox = await provider.start(SandboxSpec(image=str(sif)))
    session = sandbox.session_dir
    with caplog.at_level(logging.WARNING, logger="hpc_sandbox.singularity"):
        await sandbox.stop()
    assert "could not give back the files other users of the --fakeroot sandbox" in caplog.text
    # Here everything is the caller's anyway, so the session goes all the same.
    assert session is not None and not session.exists()
    assert await provider.wait_for_deletions(30)


@pytest.mark.parametrize(("options", "mode"), [({"fakeroot": True}, 0o755), ({}, 0o750)])
async def test_a_fakeroot_sandbox_makes_a_missing_workdir_as_docker_does(
    tmp_path, sif, fake_runtime, options, mode
):
    """The other users of a --fakeroot sandbox must be able to enter the working directory that
    the start makes: it and its missing parents get mode 755 whatever the caller's umask, as
    Docker's -w makes them. Other sandboxes make it with the caller's umask, and the start leaves
    a directory the image has as it is."""
    previous = os.umask(0o027)
    try:
        sandbox = await make_provider(tmp_path, **options).start(
            SandboxSpec(image=str(sif), workdir="/srv/work/deep")
        )
    finally:
        os.umask(previous)
    try:
        assert sandbox.session_dir is not None
        rootfs = sandbox.session_dir / "rootfs"
        made = [rootfs / "srv", rootfs / "srv" / "work", rootfs / "srv" / "work" / "deep"]
        assert [stat.S_IMODE(path.stat().st_mode) for path in made] == [mode] * 3
    finally:
        await sandbox.stop()


@pytest.mark.parametrize(("status", "expected"), [(0, 0), (1, 1)])
def test_the_give_back_fails_when_find_does(tmp_path, status, expected):
    """chown's failures on what the namespace does not map are expected and ignored, but find's
    own (a find without -user, -group or -exec {} +) fail the give-back, which the stop then
    logs."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    find = bin_dir / "find"
    find.write_text(
        f'#!/bin/sh\necho "find $*" > "{tmp_path}/find.txt"\n'
        f'[ {status} = 0 ] || echo "find: unrecognized: -user" >&2\nexit {status}\n'
    )
    find.chmod(0o755)
    env = {"PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"}
    result = subprocess.run(
        ["/bin/sh", "-c", RESTORE_OWNER_SCRIPT],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == expected, result.stderr
    called = (tmp_path / "find.txt").read_text()
    assert called.startswith("find / ") and "-xdev" in called and called.rstrip().endswith("{} +")


def test_fakeroot_needs_the_copy_layout(tmp_path, fake_runtime, monkeypatch):
    with pytest.raises(ValueError, match="--fakeroot need rootfs_layout='copy'"):
        make_provider(tmp_path, rootfs_layout="fuse-overlay", fakeroot=True)
    monkeypatch.setenv("HPC_SANDBOX_ROOTFS_LAYOUT", "fuse-overlay")
    assert make_provider(tmp_path, fakeroot=True).rootfs_layout == "copy"


async def test_commands_get_none_of_the_variables_singularity_passes_despite_cleanenv(
    provider, sif, monkeypatch
):
    monkeypatch.setenv("TERM", "xterm-host")
    monkeypatch.setenv("https_proxy", "http://user:secret@proxy:3128")
    sandbox = await provider.start(SandboxSpec(image=str(sif), env={"FROM_SPEC": "1"}))
    environment = (await sandbox.exec("env")).stdout
    assert "FROM_SPEC=1" in environment
    assert "xterm-host" not in environment and "secret" not in environment


async def test_stderr_up_to_the_limit_is_not_truncated(tmp_path, sif, fake_runtime):
    provider = make_provider(tmp_path, output_limit_bytes=4096)
    async with await provider.start(SandboxSpec(image=str(sif))) as sandbox:
        result = await sandbox.exec("head -c 4096 /dev/zero | tr '\\0' x >&2")
    assert result.stderr == "x" * 4096


async def test_a_missing_working_directory_fails_the_command_not_the_sandbox(
    provider, sif, tmp_path
):
    import shutil

    sandbox = await provider.start(SandboxSpec(image=str(sif), workdir="/work"))
    # The fake maps only path arguments, so the sandbox's files are set up from the host.
    shutil.rmtree(sandbox.session_dir / "rootfs" / "work")
    (sandbox.session_dir / "tmp" / "out.txt").write_text("payload\n")
    result = await sandbox.exec("echo ran")
    assert result.exit_code == 126 and result.stdout == ""
    assert "cannot enter the working directory" in result.stderr  # the fake shows host paths
    assert result.stderr.endswith("/work: it does not exist or cannot be reached\n")
    await sandbox.download("/tmp/out.txt", tmp_path / "out.txt")
    await sandbox.upload(tmp_path / "out.txt", "/tmp/back.txt")
    assert (sandbox.session_dir / "tmp" / "back.txt").read_text() == "payload\n"


def test_mount_points_are_made_as_docker_makes_them_whatever_the_umask(tmp_path: Path):
    from hpc_sandbox.singularity import make_mount_point

    previous = os.umask(0o077)
    try:
        make_mount_point(tmp_path, "/logs/verifier", directory=True)
        make_mount_point(tmp_path, "/etc/extra.conf", directory=False)
    finally:
        os.umask(previous)
    made = ("logs", "logs/verifier", "etc", "etc/extra.conf")
    modes = {path: stat.S_IMODE((tmp_path / path).stat().st_mode) for path in made}
    assert modes == {"logs": 0o755, "logs/verifier": 0o755, "etc": 0o755, "etc/extra.conf": 0o644}


async def test_cpus_pin_the_instance_and_commands_without_cgroups(tmp_path, sif, fake_runtime):
    """Without cgroup_limits, cpus pins both the Singularity instance and its exec commands, and
    balances across separate providers on the same node."""
    from hpc_sandbox.anchor import cpu_list

    allowed = sorted(os.sched_getaffinity(0))
    if len(allowed) < 5:
        pytest.skip("needs 5 CPUs")
    providers = [
        make_provider(tmp_path, scratch_root=tmp_path / f"scratch-{index}") for index in range(2)
    ]
    sandboxes = []
    try:
        for provider in providers:
            sandboxes.append(await provider.start(SandboxSpec(image=str(sif), cpus=1)))
            sandboxes.append(await provider.start(SandboxSpec(image=str(sif), cpus=1.5)))
        cpus = []
        for sandbox in sandboxes:
            owner = json.loads((sandbox.session_dir / "owner.json").read_text())
            instance_cpus = os.sched_getaffinity(owner["instance_pid"])
            result = await sandbox.exec("grep Cpus_allowed_list /proc/self/status")
            assert result.exit_code == 0, result.stderr
            exec_cpus = cpu_list(result.stdout.split()[-1])
            assert exec_cpus == instance_cpus
            cpus.append(instance_cpus)
        assert [len(found) for found in cpus] == [1, 2, 1, 2]
        if len(allowed) >= 6:
            assert len(set().union(*cpus)) == 6, cpus  # no CPU twice
        unpinned = await providers[0].start(SandboxSpec(image=str(sif), cpus=len(allowed)))
        sandboxes.append(unpinned)
        owner = json.loads((unpinned.session_dir / "owner.json").read_text())
        assert os.sched_getaffinity(owner["instance_pid"]) == set(allowed)
    finally:
        for sandbox in sandboxes:
            await sandbox.stop()


async def test_cgroup_limits_leaves_cpu_affinity_unpinned(tmp_path, sif, fake_runtime):
    allowed = os.sched_getaffinity(0)
    if len(allowed) < 2:
        pytest.skip("needs 2 CPUs")
    provider = make_provider(tmp_path, cgroup_limits=True)
    sandbox = await provider.start(SandboxSpec(image=str(sif), cpus=1))
    try:
        (start,) = fake_runtime.calls("instance", "start")
        assert option_values(start, "--cpus") == ["1"]
        owner = json.loads((sandbox.session_dir / "owner.json").read_text())
        assert os.sched_getaffinity(owner["instance_pid"]) == allowed
    finally:
        await sandbox.stop()


def test_the_launchers_pin_form_keeps_a_command_to_its_cpus():
    import subprocess
    import sys

    from hpc_sandbox.anchor import cpu_list, pin_command

    allowed = sorted(os.sched_getaffinity(0))
    cpu = allowed[-1]
    result = subprocess.run(
        pin_command([cpu], ["sh", "-c", "grep Cpus_allowed_list /proc/self/status"]),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert cpu_list(result.stdout.split()[-1]) == {cpu}
    assert pin_command(None, ["true"]) == ["true"]
    assert pin_command([], ["true"]) == ["true"]
    assert pin_command([cpu], ["true"])[0] == sys.executable
    fast = subprocess.run(
        pin_command(
            [cpu], ["sh", "-c", "grep Cpus_allowed_list /proc/self/status"], prefer_taskset=True
        ),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert fast.returncode == 0, fast.stderr
    assert cpu_list(fast.stdout.split()[-1]) == {cpu}


def test_cpus_in_use_identifies_every_sandbox_and_service_process():
    from hpc_sandbox.cpus import ANCHOR_SCRIPT, _process_sandbox_cpus

    pid = os.getpid()
    self_cpus = set(os.sched_getaffinity(pid))
    anchor = str(ANCHOR_SCRIPT)
    sid = "hpcsb-" + "a" * 32
    assert _process_sandbox_cpus(
        ["python", "-I", "-S", anchor, "pin", "0,2", "--", "singularity", "instance", "start", sid],
        pid,
    ) == (sid, {0, 2})
    # Short-lived pinned exec / nsenter commands are not counted as separate sandboxes.
    assert (
        _process_sandbox_cpus(
            [
                "python",
                "-I",
                "-S",
                anchor,
                "pin",
                "0,2",
                "--",
                "singularity",
                "exec",
                f"instance://{sid}",
                "sh",
            ],
            pid,
        )
        is None
    )
    assert _process_sandbox_cpus(
        ["python", "-I", "-S", anchor, "1", "host", "--cpus", "1,3", "--", "enroot", "start", sid],
        pid,
    ) == (sid, {1, 3})
    assert _process_sandbox_cpus(
        [
            "python",
            "-I",
            "-S",
            anchor,
            "1",
            "join",
            "2",
            "--cpus",
            "4-5",
            "--",
            "singularity",
            "exec",
            "/r",
            "/bin/sh",
            "-c",
            "script",
            sid,
            "app",
        ],
        pid,
    ) == (sid, {4, 5})
    # Non-idle Singularity pod services pass a custom command with no bare ID token in argv;
    # the sandbox ID lives in the rootfs/bind paths.
    assert _process_sandbox_cpus(
        [
            "python",
            "-I",
            "-S",
            anchor,
            "1",
            "join",
            "2",
            "--cpus",
            "4-5",
            "--",
            "singularity",
            "exec",
            "--bind",
            f"/scratch/{sid}/tmp:/tmp:rw",
            f"/scratch/{sid}/rootfs",
            "redis-server",
            "--port",
            "6379",
        ],
        pid,
    ) == (sid, {4, 5})
    assert _process_sandbox_cpus(
        [
            "python",
            "-I",
            "-S",
            anchor,
            "1",
            "exec",
            "--cpus",
            "6",
            "--",
            "runsc",
            "--rootless",
            "run",
            sid,
        ],
        pid,
    ) == (sid, {6})
    assert _process_sandbox_cpus(
        [
            "python",
            "-I",
            "-S",
            anchor,
            "1",
            "gvisor-service",
            "2",
            "--cpus",
            "7",
            "--",
            "runsc",
            "--rootless",
            "run",
            sid,
        ],
        pid,
    ) == (sid, {7})
    assert _process_sandbox_cpus([f"Singularity instance: user [{sid}]"], pid) == (sid, self_cpus)
    assert _process_sandbox_cpus([f"Apptainer instance: user [{sid}]"], pid) == (sid, self_cpus)
    assert _process_sandbox_cpus(["runsc", "--rootless", "run", sid], pid) == (sid, self_cpus)
