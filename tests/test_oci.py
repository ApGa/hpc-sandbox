"""Unit tests for direct OCI image pulling, layer extraction, and GvisorProvider(images='oci')."""

from __future__ import annotations

import hashlib
import http.server
import io
import json
import os
import stat
import tarfile
import threading
from pathlib import Path
from typing import Any

import pytest

from conftest import hide_from_path, make_gvisor_provider, make_provider
from hpc_sandbox import PodSpec, SandboxError, SandboxSpec, ServiceSpec
from hpc_sandbox.cli import main as cli_main
from hpc_sandbox.gvisor import OCI_CONFIG_FILE, PROVIDER_DIR
from hpc_sandbox.oci import (
    OCI_INDEX_MEDIA_TYPE,
    OCI_LAYOUT_CONTENT,
    OCI_MANIFEST_MEDIA_TYPE,
    OciImages,
    extract_oci,
    host_platform,
    oci_environment,
    pack_oci_directory,
    parse_registry_reference,
    pull_oci_image,
    validate_oci_archive,
)


def _tar_layer(
    entries: list[tuple[str, bytes | str | None, dict[str, Any]]], *, gz: bool = True
) -> bytes:
    """Build a tar (optionally gzipped) layer from (name, content_or_link, opts) tuples."""
    buf = io.BytesIO()
    mode = "w:gz" if gz else "w"
    with tarfile.open(fileobj=buf, mode=mode) as tf:
        for name, content, opts in entries:
            info = tarfile.TarInfo(name=name)
            info.mode = opts.get("mode", 0o644)
            kind = opts.get("type", "file")
            if kind == "dir":
                info.type = tarfile.DIRTYPE
                info.mode = opts.get("mode", 0o755)
                tf.addfile(info)
            elif kind == "symlink":
                info.type = tarfile.SYMTYPE
                assert isinstance(content, str)
                info.linkname = content
                tf.addfile(info)
            elif kind == "link":
                info.type = tarfile.LNKTYPE
                assert isinstance(content, str)
                info.linkname = content
                tf.addfile(info)
            else:
                data = content.encode() if isinstance(content, str) else (content or b"")
                info.size = len(data)
                tf.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def _make_oci_layout(
    target: Path,
    layers: list[bytes],
    *,
    env: list[str] = ("PATH=/usr/local/bin:/usr/bin:/bin", "FROM_OCI=yes"),
    archive: bool = True,
    multi_arch: bool = False,
) -> Path:
    """Write a valid OCI Image Layout either as a .oci.tar archive or as a directory."""
    arch, variant = host_platform()
    config_bytes = json.dumps(
        {
            "architecture": arch,
            "os": "linux",
            "config": {"Env": list(env), "WorkingDir": "/app"},
        }
    ).encode()
    config_hex = hashlib.sha256(config_bytes).hexdigest()

    blobs: dict[str, bytes] = {config_hex: config_bytes}
    layer_descs = []
    for blob in layers:
        h = hashlib.sha256(blob).hexdigest()
        blobs[h] = blob
        mt = (
            "application/vnd.oci.image.layer.v1.tar+gzip"
            if blob[:2] == b"\x1f\x8b"
            else "application/vnd.oci.image.layer.v1.tar"
        )
        layer_descs.append({"mediaType": mt, "digest": f"sha256:{h}", "size": len(blob)})

    manifest_bytes = json.dumps(
        {
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST_MEDIA_TYPE,
            "config": {
                "mediaType": "application/vnd.oci.image.config.v1+json",
                "digest": f"sha256:{config_hex}",
                "size": len(config_bytes),
            },
            "layers": layer_descs,
        }
    ).encode()
    manifest_hex = hashlib.sha256(manifest_bytes).hexdigest()
    blobs[manifest_hex] = manifest_bytes

    manifests = []
    if multi_arch:
        other_arch = "arm64" if arch != "arm64" else "amd64"
        manifests.append(
            {
                "mediaType": OCI_MANIFEST_MEDIA_TYPE,
                "digest": "sha256:" + "0" * 64,
                "size": 10,
                "platform": {"os": "linux", "architecture": other_arch},
            }
        )
    plat: dict[str, str] = {"os": "linux", "architecture": arch}
    if variant:
        plat["variant"] = variant
    manifests.append(
        {
            "mediaType": OCI_MANIFEST_MEDIA_TYPE,
            "digest": f"sha256:{manifest_hex}",
            "size": len(manifest_bytes),
            "platform": plat,
        }
    )
    index_bytes = json.dumps(
        {"schemaVersion": 2, "mediaType": OCI_INDEX_MEDIA_TYPE, "manifests": manifests}
    ).encode()

    if not archive:
        (target / "blobs" / "sha256").mkdir(parents=True, exist_ok=True)
        (target / "oci-layout").write_bytes(OCI_LAYOUT_CONTENT)
        (target / "index.json").write_bytes(index_bytes)
        for h, data in blobs.items():
            (target / "blobs" / "sha256" / h).write_bytes(data)
        return target

    target.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(target, "w") as out:
        for name, data in (
            ("oci-layout", OCI_LAYOUT_CONTENT),
            ("index.json", index_bytes),
            *((f"blobs/sha256/{h}", data) for h, data in blobs.items()),
        ):
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            info.mode = 0o644
            out.addfile(info, io.BytesIO(data))
    return target


@pytest.mark.parametrize(
    ("ref", "expected"),
    [
        ("alpine:3.20", ("registry-1.docker.io", "library/alpine", "3.20")),
        ("docker://alpine", ("registry-1.docker.io", "library/alpine", "latest")),
        ("docker://docker.io/org/app:v1", ("registry-1.docker.io", "org/app", "v1")),
        ("ghcr.io/org/app:2.0", ("ghcr.io", "org/app", "2.0")),
        ("localhost:5000/test/img:dev", ("localhost:5000", "test/img", "dev")),
        (
            f"docker://nvcr.io/nvidia/pytorch@sha256:{'a' * 64}",
            ("nvcr.io", "nvidia/pytorch", f"sha256:{'a' * 64}"),
        ),
        ("nvcr.io#nvidia/pytorch:24.01", ("nvcr.io", "nvidia/pytorch", "24.01")),
    ],
)
def test_parse_registry_reference(ref, expected):
    assert parse_registry_reference(ref) == expected


def test_extract_oci_layers_whiteouts_opaque_symlinks_hardlinks_and_permissions(tmp_path):
    layer1 = _tar_layer(
        [
            ("etc", None, {"type": "dir", "mode": 0o555}),
            ("etc/keep.txt", "keep\n", {"mode": 0o444}),
            ("etc/remove.txt", "gone\n", {"mode": 0o644}),
            ("var/data", None, {"type": "dir", "mode": 0o755}),
            ("var/data/old1.txt", "old1\n", {}),
            ("var/data/sub/old2.txt", "old2\n", {}),
            ("bin/tool", "#!/bin/sh\necho hi\n", {"mode": 0o755}),
            ("bin/tool-hard", "bin/tool", {"type": "link"}),
            ("bin/tool-sym", "tool", {"type": "symlink"}),
        ],
        gz=True,
    )
    layer2 = _tar_layer(
        [
            ("etc/.wh.remove.txt", b"", {}),
            ("etc/added.txt", "added\n", {"mode": 0o644}),
            ("var/data/.wh..wh..opq", b"", {}),
            ("var/data/fresh.txt", "fresh\n", {}),
        ],
        gz=False,
    )
    archive = _make_oci_layout(
        tmp_path / "img.oci.tar",
        [layer1, layer2],
        env=["PATH=/custom:/bin", "FOO=bar=baz"],
        multi_arch=True,
    )
    assert validate_oci_archive(archive)

    rootfs = tmp_path / "rootfs"
    cfg = extract_oci(archive, rootfs)
    assert oci_environment(cfg.env) == {"PATH": "/custom:/bin", "FOO": "bar=baz"}
    assert cfg.working_dir == "/app"

    assert (rootfs / "etc/keep.txt").read_text() == "keep\n"
    assert not (rootfs / "etc/remove.txt").exists()
    assert (rootfs / "etc/added.txt").read_text() == "added\n"
    assert not (rootfs / "var/data/old1.txt").exists()
    assert not (rootfs / "var/data/sub").exists()
    assert (rootfs / "var/data/fresh.txt").read_text() == "fresh\n"
    assert (rootfs / "bin/tool-sym").is_symlink()
    assert os.readlink(rootfs / "bin/tool-sym") == "tool"
    assert (rootfs / "bin/tool").stat().st_ino == (rootfs / "bin/tool-hard").stat().st_ino
    # Read-only etc directory restored with owner r+x so gofer can read.
    assert stat.S_IMODE((rootfs / "etc").stat().st_mode) == 0o555


def test_extract_oci_refuses_path_traversal(tmp_path):
    evil = _tar_layer([("../escape.txt", "nope\n", {})])
    archive = _make_oci_layout(tmp_path / "evil.oci.tar", [evil])
    with pytest.raises(SandboxError, match="escapes rootfs"):
        extract_oci(archive, tmp_path / "rootfs")


def test_pack_oci_directory_and_oci_images_validation(tmp_path):
    layer = _tar_layer([("app/hello.txt", "hello\n", {})])
    oci_dir = _make_oci_layout(tmp_path / "my-oci-dir", [layer], archive=False)
    packed = tmp_path / "packed.oci.tar"
    pack_oci_directory(oci_dir, packed)
    assert validate_oci_archive(packed)

    fmt = OciImages()
    fmt.check(str(packed))
    fmt.check(f"oci-archive:{packed}")
    fmt.check(f"oci:{oci_dir}")
    fmt.check(str(oci_dir))
    fmt.check("docker://alpine:3.20")
    with pytest.raises(ValueError, match="images='sif'"):
        fmt.check("/tmp/task.sif")
    with pytest.raises(ValueError, match="images='enroot'"):
        fmt.check("/tmp/task.sqsh")
    with pytest.raises(ValueError, match="cannot pull oras://"):
        fmt.check("oras://example.com/repo:1")


def test_pull_oci_image_from_mock_registry_with_bearer_auth_and_index(tmp_path):
    layer = _tar_layer([("etc/motd", "from-registry\n", {})])
    oci_dir = _make_oci_layout(
        tmp_path / "src-oci",
        [layer],
        env=["PATH=/bin", "GREETING=hello-oci"],
        archive=False,
        multi_arch=True,
    )
    index_bytes = (oci_dir / "index.json").read_bytes()
    blobs = {f"sha256:{p.name}": p.read_bytes() for p in (oci_dir / "blobs/sha256").iterdir()}
    token_value = "secret-bearer-token"
    seen_auth: list[str | None] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_GET(self):
            if self.path.startswith("/token"):
                body = json.dumps({"token": token_value}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            auth = self.headers.get("Authorization")
            seen_auth.append(auth)
            if auth != f"Bearer {token_value}":
                host, port = self.server.server_address
                self.send_response(401)
                self.send_header(
                    "WWW-Authenticate",
                    f'Bearer realm="http://{host}:{port}/token",service="test",scope="repository:org/app:pull"',
                )
                self.end_headers()
                return

            if self.path == "/v2/org/app/manifests/v1":
                self.send_response(200)
                self.send_header("Content-Type", OCI_INDEX_MEDIA_TYPE)
                self.send_header("Content-Length", str(len(index_bytes)))
                self.end_headers()
                self.wfile.write(index_bytes)
                return

            if self.path.startswith("/v2/org/app/manifests/sha256:") or self.path.startswith(
                "/v2/org/app/blobs/sha256:"
            ):
                digest = "sha256:" + self.path.rsplit("sha256:", 1)[1]
                data = blobs.get(digest)
                if data is None:
                    self.send_response(404)
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return

            self.send_response(404)
            self.end_headers()

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    host, port = server.server_address
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        out = tmp_path / "pulled.oci.tar"
        pull_oci_image(f"docker://{host}:{port}/org/app:v1", out, timeout_s=30.0, scheme="http")
    finally:
        server.shutdown()
        server.server_close()

    assert validate_oci_archive(out)
    assert None in seen_auth and f"Bearer {token_value}" in seen_auth
    rootfs = tmp_path / "extracted"
    cfg = extract_oci(out, rootfs)
    assert (rootfs / "etc/motd").read_text() == "from-registry\n"
    assert oci_environment(cfg.env) == {"PATH": "/bin", "GREETING": "hello-oci"}


_ROOTFS_DIRS = [
    (d, None, {"type": "dir", "mode": 0o755})
    for d in (
        *[
            n
            for n in ("bin", "sbin", "usr", "lib", "lib32", "lib64", "libx32")
            if Path(f"/{n}").is_dir()
        ],
        "etc",
        "tmp",
        "root",
    )
]


async def test_gvisor_provider_runs_oci_images_without_singularity_or_enroot(
    tmp_path, fake_runsc, monkeypatch
):
    hide_from_path(monkeypatch, "singularity", "apptainer", "enroot")
    layer = _tar_layer([*_ROOTFS_DIRS, ("app/data.txt", "oci-data\n", {})])
    oci_archive = _make_oci_layout(
        tmp_path / "images" / "task.oci.tar",
        [layer],
        env=["PATH=/usr/bin:/bin", "OCI_TEST=hello"],
    )
    provider = make_gvisor_provider(tmp_path)
    assert provider.image_kind == "oci"

    spec = SandboxSpec(image=str(oci_archive), workdir="/app")
    async with await provider.start(spec) as sandbox:
        assert (sandbox._lower / PROVIDER_DIR / OCI_CONFIG_FILE).is_file()
        assert (sandbox._lower / "app/data.txt").read_text() == "oci-data\n"
        res = await sandbox.exec('echo "$OCI_TEST|$PATH"')
        assert res.exit_code == 0
        assert res.stdout.strip() == "hello|/usr/bin:/bin"

        snap = await sandbox.snapshot()
        assert snap.metadata["images"] == "oci"

    async with await provider.restore(snap, spec) as restored:
        res = await restored.exec('echo "$OCI_TEST"')
        assert res.exit_code == 0 and res.stdout.strip() == "hello"


async def test_gvisor_provider_runs_local_oci_layout_directory(tmp_path, fake_runsc, monkeypatch):
    hide_from_path(monkeypatch, "singularity", "apptainer", "enroot")
    layer = _tar_layer([*_ROOTFS_DIRS, ("app/marker.txt", "from-dir\n", {})])
    oci_dir = _make_oci_layout(tmp_path / "local-oci-dir", [layer], archive=False)
    provider = make_gvisor_provider(tmp_path, images="oci")
    async with await provider.start(SandboxSpec(image=f"oci:{oci_dir}")) as sandbox:
        assert (sandbox._lower / "app/marker.txt").read_text() == "from-dir\n"


async def test_singularity_pod_can_run_gvisor_service_with_oci_images(
    tmp_path, fake_runsc, fake_runtime
):
    layer = _tar_layer([*_ROOTFS_DIRS, ("app/svc.txt", "svc-oci\n", {})])
    oci_archive = _make_oci_layout(tmp_path / "images" / "judge.oci.tar", [layer])
    gvisor = make_gvisor_provider(tmp_path, images="oci")
    provider = make_provider(tmp_path, gvisor=gvisor)
    pod = await provider.start_pod(PodSpec())
    try:
        service = await pod.start_service(
            ServiceSpec("judge", SandboxSpec(image=str(oci_archive)), runtime="gvisor")
        )
        assert (service._lower / "app/svc.txt").read_text() == "svc-oci\n"
    finally:
        await pod.stop()


def test_doctor_reports_oci_images_when_neither_singularity_nor_enroot_is_present(
    tmp_path, fake_runsc, monkeypatch, capsys
):
    hide_from_path(monkeypatch, "singularity", "apptainer", "enroot")
    scratch = tmp_path / "scratch"
    cache = tmp_path / "cache"
    code = cli_main(
        [
            "doctor",
            "--runtime",
            "gvisor",
            "--scratch-root",
            str(scratch),
            "--image-cache",
            str(cache),
        ]
    )
    out = capsys.readouterr().out
    assert code == 0, out
    assert "[  ok] images: OCI images, pulled and extracted directly" in out
