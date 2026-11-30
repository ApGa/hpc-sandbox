"""Direct OCI image pulling and rootfs extraction, with Python's standard library alone.

Gives :class:`~hpc_sandbox.gvisor.GvisorProvider` (``images="oci"``) complete independence from
Singularity/Apptainer and enroot:

- **Pulling** (:class:`OciImages`): speaks the OCI Distribution Spec v2 HTTP protocol over
  ``urllib.request`` (anonymous Bearer tokens and ``~/.docker/config.json`` Basic auth, stripping
  ``Authorization`` on cross-origin blob CDN redirects), resolves multi-arch OCI Image Indexes
  and Docker Manifest Lists to ``linux/<host-arch>``, verifies every blob's SHA-256, and writes a
  standard uncompressed OCI Image Layout archive (``.oci.tar`` containing ``oci-layout``,
  ``index.json`` and ``blobs/sha256/<hex>``).  Also accepts local OCI archive tarballs
  (``oci-archive:/path/to.tar``, ``/path/to/image.oci.tar``, ``/path/to/image.tar``) and local
  OCI layout directories (``oci:/path/to/dir`` or a directory containing ``oci-layout`` and
  ``index.json``).
- **Extraction** (:func:`extract_oci`): applies OCI layers in order using Python's ``tarfile``
  (uncompressed, gzip, bzip2, xz, and zstd via ``compression.zstd`` on Python 3.14+ or ``zstd`` on
  ``PATH``), honoring OCI whiteouts (``.wh..wh..opq`` opaque directories and ``.wh.<name>``
  deletions), preventing path-traversal and symlink escapes, restoring modes safely for rootless
  extraction, and returning the image's OCI config (``Env``, ``WorkingDir``, ``Entrypoint``,
  ``Cmd``, ``User``).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import importlib
import io
import json
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .images import (
    DIGEST,
    LOCAL_PREFIXES,
    SQUASHFS_MAGIC,
    SQUASHFS_SUFFIXES,
    file_magic,
    is_sif,
    local_path,
)
from .process import ProcessResult
from .types import SandboxError

OCI_LAYOUT_CONTENT = json.dumps({"imageLayoutVersion": "1.0.0"}).encode()
OCI_INDEX_MEDIA_TYPE = "application/vnd.oci.image.index.v1+json"
DOCKER_LIST_MEDIA_TYPE = "application/vnd.docker.distribution.manifest.list.v2+json"
OCI_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
DOCKER_MANIFEST_MEDIA_TYPE = "application/vnd.docker.distribution.manifest.v2+json"
_ACCEPT_MANIFEST = ", ".join(
    (
        OCI_INDEX_MEDIA_TYPE,
        DOCKER_LIST_MEDIA_TYPE,
        OCI_MANIFEST_MEDIA_TYPE,
        DOCKER_MANIFEST_MEDIA_TYPE,
    )
)
_INDEX_TYPES = frozenset({OCI_INDEX_MEDIA_TYPE, DOCKER_LIST_MEDIA_TYPE})
_MANIFEST_TYPES = frozenset({OCI_MANIFEST_MEDIA_TYPE, DOCKER_MANIFEST_MEDIA_TYPE})

_DOCKER_HUB = "registry-1.docker.io"
_DOCKER_HUB_ALIASES = frozenset({"docker.io", "index.docker.io", "registry-1.docker.io"})
_SHA256_DIGEST = re.compile(r"^sha256:([0-9a-f]{64})$")
_WHITEOUT_PREFIX = ".wh."
_OPAQUE_WHITEOUT = ".wh..wh..opq"
_OCI_ARCHIVE_PREFIX = "oci-archive:"
_OCI_DIR_PREFIX = "oci:"
_ARCHIVE_SUFFIXES = (".oci.tar", ".tar")
_UNSUPPORTED_SCHEMES = ("oras://", "library://", "shub://", "http://", "https://")
_AUTH_PARAM = re.compile(r'([A-Za-z0-9_-]+)="((?:\\.|[^"\\])*)"')

_ARCH_MAP = {
    "x86_64": ("amd64", None),
    "amd64": ("amd64", None),
    "aarch64": ("arm64", None),
    "arm64": ("arm64", None),
    "armv7l": ("arm", "v7"),
    "armv6l": ("arm", "v6"),
    "ppc64le": ("ppc64le", None),
    "s390x": ("s390x", None),
    "riscv64": ("riscv64", None),
}


@dataclass(frozen=True)
class OciImageConfig:
    """Runtime defaults read from an OCI image's config JSON."""

    env: tuple[str, ...] = ()
    working_dir: str | None = None
    entrypoint: tuple[str, ...] = ()
    cmd: tuple[str, ...] = ()
    user: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "env": list(self.env),
            "working_dir": self.working_dir,
            "entrypoint": list(self.entrypoint),
            "cmd": list(self.cmd),
            "user": self.user,
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> OciImageConfig:
        return cls(
            env=tuple(str(item) for item in (data.get("env") or ())),
            working_dir=data.get("working_dir") or None,
            entrypoint=tuple(str(item) for item in (data.get("entrypoint") or ())),
            cmd=tuple(str(item) for item in (data.get("cmd") or ())),
            user=data.get("user") or None,
        )


def oci_environment(entries: Iterable[str]) -> dict[str, str]:
    """Parse an OCI image config's ``Env`` list (``["KEY=VALUE", ...]``) into a dict."""
    env: dict[str, str] = {}
    for entry in entries:
        key, sep, value = entry.partition("=")
        if sep and key:
            env[key] = value
    return env


def host_platform() -> tuple[str, str | None]:
    """The OCI ``(architecture, variant)`` for this Linux host."""
    machine = platform.machine().lower()
    return _ARCH_MAP.get(machine, (machine, None))


def parse_registry_reference(reference: str) -> tuple[str, str, str]:
    """Split a remote OCI reference into ``(registry, repository, ref)``.

    Accepts ``docker://repo:tag``, ``docker://repo@sha256:...``, enroot's ``registry#repo:tag``,
    or a bare ``repo:tag``. Defaults to Docker Hub (``registry-1.docker.io``), ``library/`` for
    single-segment Docker Hub repos, and tag ``latest`` when neither tag nor digest is given.
    """
    raw = reference.strip()
    if raw.startswith("docker://"):
        raw = raw.removeprefix("docker://")
    raw = raw.replace("#", "/", 1)
    if not raw:
        raise ValueError(f"empty OCI image reference: {reference!r}")

    digest: str | None = None
    if "@" in raw:
        name_part, digest = raw.rsplit("@", 1)
        if not _SHA256_DIGEST.fullmatch(digest):
            raise ValueError(f"unsupported OCI digest in {reference!r}: {digest!r}")
    else:
        name_part = raw

    # A tag follows the last ':' only if it appears after the last '/'.
    tag: str | None = None
    last_slash = name_part.rfind("/")
    last_colon = name_part.rfind(":")
    if last_colon > last_slash:
        tag = name_part[last_colon + 1 :]
        name_part = name_part[:last_colon]
        if not tag:
            raise ValueError(f"empty tag in OCI image reference: {reference!r}")

    parts = name_part.split("/", 1)
    if len(parts) == 2 and ("." in parts[0] or ":" in parts[0] or parts[0] == "localhost"):
        registry, repo = parts[0], parts[1]
    else:
        registry, repo = _DOCKER_HUB, name_part

    if registry in _DOCKER_HUB_ALIASES:
        registry = _DOCKER_HUB
        if "/" not in repo:
            repo = f"library/{repo}"
    if not repo:
        raise ValueError(f"missing repository in OCI image reference: {reference!r}")

    ref = digest if digest is not None else (tag or "latest")
    return registry, repo, ref


def _is_oci_dir_ref(reference: str) -> bool:
    if reference.startswith(_OCI_DIR_PREFIX):
        return True
    if reference.startswith(LOCAL_PREFIXES):
        path = local_path(reference)
        if path.is_dir():
            return True
    return False


def _oci_dir_path(reference: str) -> Path:
    if reference.startswith(_OCI_DIR_PREFIX):
        raw = reference.removeprefix(_OCI_DIR_PREFIX)
        # Strip optional :tag suffix on oci:/path/dir:tag only when path doesn't exist as-is.
        candidate = Path(raw).expanduser()
        if not candidate.exists() and ":" in raw:
            base, _ = raw.rsplit(":", 1)
            if Path(base).expanduser().exists():
                candidate = Path(base).expanduser()
        return candidate.resolve()
    return local_path(reference)


def _is_oci_archive_ref(reference: str) -> bool:
    if reference.startswith(_OCI_ARCHIVE_PREFIX):
        return True
    stripped = DIGEST.sub("", reference)
    if stripped.endswith(_ARCHIVE_SUFFIXES):
        return True
    if reference.startswith(LOCAL_PREFIXES):
        path = local_path(reference)
        return not path.is_dir()
    return False


def _archive_path(reference: str) -> Path:
    cleaned = reference.removeprefix(_OCI_ARCHIVE_PREFIX)
    return local_path(cleaned)


def _strip_oci_archive_prefix(reference: str) -> str:
    return reference.removeprefix(_OCI_ARCHIVE_PREFIX)


class _CrossOriginRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Strip ``Authorization`` when following a redirect to another host (e.g. CDN blob storage)."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is None:
            return None
        old_host = urllib.parse.urlsplit(req.full_url).netloc
        new_host = urllib.parse.urlsplit(redirected.full_url).netloc
        if old_host != new_host:
            redirected.remove_header("Authorization")
            redirected.remove_header("authorization")
        return redirected


def _load_docker_basic_auth(registry: str) -> str | None:
    """Return a ``Basic <b64>`` Authorization header value from Docker's config.json, if any."""
    config_dir = Path(os.environ.get("DOCKER_CONFIG") or (Path.home() / ".docker"))
    config_path = config_dir / "config.json"
    try:
        data = json.loads(config_path.read_text())
    except (OSError, ValueError):
        return None
    auths = data.get("auths")
    if not isinstance(auths, dict):
        return None
    candidates = [
        registry,
        f"https://{registry}",
        f"https://{registry}/v1/",
        f"https://{registry}/v2/",
    ]
    if registry == _DOCKER_HUB:
        candidates.extend(
            (
                "https://index.docker.io/v1/",
                "https://index.docker.io/v2/",
                "index.docker.io",
                "docker.io",
                "https://docker.io",
            )
        )
    for key in candidates:
        entry = auths.get(key)
        if isinstance(entry, dict) and isinstance(entry.get("auth"), str) and entry["auth"]:
            return f"Basic {entry['auth']}"
        if isinstance(entry, dict) and entry.get("username") and entry.get("password"):
            raw = f"{entry['username']}:{entry['password']}".encode()
            return f"Basic {base64.b64encode(raw).decode('ascii')}"
    return None


class _RegistryClient:
    """Minimal OCI Distribution Spec v2 HTTP client using stdlib ``urllib``."""

    def __init__(self, registry: str, *, scheme: str = "https", deadline: float) -> None:
        self.registry = registry
        self.scheme = scheme
        self.deadline = deadline
        self._token: str | None = None
        self._basic: str | None = _load_docker_basic_auth(registry)
        self._opener = urllib.request.build_opener(_CrossOriginRedirectHandler())

    def _remaining(self) -> float:
        left = self.deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError(f"timed out pulling from {self.registry}")
        return left

    def _request(
        self, url: str, *, headers: Mapping[str, str] = (), retry_auth: bool = True
    ) -> tuple[bytes, Mapping[str, str]]:
        req_headers = dict(headers)
        if self._token:
            req_headers["Authorization"] = f"Bearer {self._token}"
        elif self._basic:
            req_headers["Authorization"] = self._basic
        request = urllib.request.Request(url, headers=req_headers)
        try:
            with self._opener.open(request, timeout=self._remaining()) as response:
                return response.read(), dict(response.headers.items())
        except urllib.error.HTTPError as err:
            if err.code == 401 and retry_auth:
                www_auth = err.headers.get("WWW-Authenticate", "")
                if self._authenticate(www_auth):
                    return self._request(url, headers=headers, retry_auth=False)
            detail = ""
            with suppress(Exception):
                detail = err.read().decode("utf-8", errors="replace").strip()[:300]
            raise SandboxError(
                f"OCI registry {self.registry} returned HTTP {err.code} for {url}: "
                f"{detail or err.reason}"
            ) from err

    def _download_blob(self, url: str, target: Path, expected_digest: str) -> int:
        for attempt in range(2):
            req_headers: dict[str, str] = {}
            if self._token:
                req_headers["Authorization"] = f"Bearer {self._token}"
            elif self._basic:
                req_headers["Authorization"] = self._basic
            request = urllib.request.Request(url, headers=req_headers)
            try:
                hasher = hashlib.sha256()
                size = 0
                with self._opener.open(request, timeout=self._remaining()) as response:
                    with target.open("wb") as out:
                        while chunk := response.read(1024 * 1024):
                            hasher.update(chunk)
                            out.write(chunk)
                            size += len(chunk)
                actual = f"sha256:{hasher.hexdigest()}"
                if actual != expected_digest:
                    raise SandboxError(
                        f"OCI blob digest mismatch for {url}: "
                        f"got {actual}, expected {expected_digest}"
                    )
                return size
            except urllib.error.HTTPError as err:
                if err.code == 401 and attempt == 0:
                    www_auth = err.headers.get("WWW-Authenticate", "")
                    if self._authenticate(www_auth):
                        continue
                detail = ""
                with suppress(Exception):
                    detail = err.read().decode("utf-8", errors="replace").strip()[:300]
                raise SandboxError(
                    f"OCI registry {self.registry} returned HTTP {err.code} downloading {url}: "
                    f"{detail or err.reason}"
                ) from err
        raise SandboxError(f"failed to authenticate blob download from {url}")

    def _authenticate(self, challenge: str) -> bool:
        if not challenge.lower().startswith("bearer "):
            return False
        params = dict(_AUTH_PARAM.findall(challenge[7:]))
        realm = params.get("realm")
        if not realm:
            return False
        query: dict[str, str] = {}
        if "service" in params:
            query["service"] = params["service"]
        if "scope" in params:
            query["scope"] = params["scope"]
        sep = "&" if "?" in realm else "?"
        token_url = f"{realm}{sep}{urllib.parse.urlencode(query)}" if query else realm
        headers = {"Authorization": self._basic} if self._basic else {}
        request = urllib.request.Request(token_url, headers=headers)
        try:
            with self._opener.open(request, timeout=self._remaining()) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except Exception as exc:
            raise SandboxError(f"OCI token request to {realm} failed: {exc}") from exc
        token = payload.get("token") or payload.get("access_token")
        if not isinstance(token, str) or not token:
            return False
        self._token = token
        return True

    def get_manifest(self, repo: str, ref: str) -> tuple[bytes, dict[str, Any]]:
        url = f"{self.scheme}://{self.registry}/v2/{repo}/manifests/{ref}"
        raw, _headers = self._request(url, headers={"Accept": _ACCEPT_MANIFEST})
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise SandboxError(f"malformed OCI manifest from {url}")
        return raw, data

    def fetch_blob(self, repo: str, digest: str, target: Path) -> int:
        url = f"{self.scheme}://{self.registry}/v2/{repo}/blobs/{digest}"
        return self._download_blob(url, target, digest)


def _select_platform_manifest(index: Mapping[str, Any]) -> str:
    """Pick the ``linux/<host-arch>`` manifest digest from an OCI Index / Docker Manifest List."""
    manifests = index.get("manifests")
    if not isinstance(manifests, list) or not manifests:
        raise SandboxError("OCI image index contains no manifests")
    want_arch, want_variant = host_platform()
    fallback: str | None = None
    for entry in manifests:
        if not isinstance(entry, dict):
            continue
        digest = entry.get("digest")
        if not isinstance(digest, str) or not _SHA256_DIGEST.fullmatch(digest):
            continue
        plat = entry.get("platform") or {}
        if not isinstance(plat, dict):
            continue
        os_name = plat.get("os")
        arch = plat.get("architecture")
        variant = plat.get("variant")
        if os_name == "unknown" or arch == "unknown":
            continue
        if os_name == "linux" and arch == want_arch:
            if want_variant is None or variant == want_variant:
                return digest
            if fallback is None:
                fallback = digest
    if fallback is not None:
        return fallback
    available = [
        f"{(m.get('platform') or {}).get('os')}/{(m.get('platform') or {}).get('architecture')}"
        for m in manifests
        if isinstance(m, dict)
    ]
    raise SandboxError(
        f"no linux/{want_arch} manifest in OCI index (available: {', '.join(available) or 'none'})"
    )


def _add_bytes_to_tar(archive: tarfile.TarFile, name: str, data: bytes) -> None:
    info = tarfile.TarInfo(name=name)
    info.size = len(data)
    info.mode = 0o644
    archive.addfile(info, io.BytesIO(data))


def _write_oci_archive(
    target: Path,
    manifest_bytes: bytes,
    manifest_media_type: str,
    blobs: Mapping[str, Path],
) -> None:
    """Write a standard uncompressed OCI Image Layout archive (``.oci.tar``) to ``target``."""
    manifest_hex = hashlib.sha256(manifest_bytes).hexdigest()
    index = {
        "schemaVersion": 2,
        "mediaType": OCI_INDEX_MEDIA_TYPE,
        "manifests": [
            {
                "mediaType": manifest_media_type,
                "digest": f"sha256:{manifest_hex}",
                "size": len(manifest_bytes),
            }
        ],
    }
    index_bytes = (json.dumps(index, indent=2) + "\n").encode("utf-8")
    with tarfile.open(target, "w") as out:
        _add_bytes_to_tar(out, "oci-layout", OCI_LAYOUT_CONTENT)
        _add_bytes_to_tar(out, "index.json", index_bytes)
        _add_bytes_to_tar(out, f"blobs/sha256/{manifest_hex}", manifest_bytes)
        for digest, blob_path in blobs.items():
            hex_digest = digest.removeprefix("sha256:")
            out.add(blob_path, arcname=f"blobs/sha256/{hex_digest}", recursive=False)


def pull_oci_image(
    reference: str, target: Path, *, timeout_s: float = 300.0, scheme: str = "https"
) -> None:
    """Pull a remote OCI image or pack a local OCI layout directory into an ``.oci.tar``."""
    if _is_oci_dir_ref(reference):
        pack_oci_directory(_oci_dir_path(reference), target)
        return

    registry, repo, ref = parse_registry_reference(reference)
    deadline = time.monotonic() + timeout_s
    client = _RegistryClient(registry, scheme=scheme, deadline=deadline)

    manifest_bytes, manifest = client.get_manifest(repo, ref)
    media_type = manifest.get("mediaType")
    if media_type in _INDEX_TYPES or ("manifests" in manifest and "layers" not in manifest):
        child_digest = _select_platform_manifest(manifest)
        manifest_bytes, manifest = client.get_manifest(repo, child_digest)
        actual_hex = hashlib.sha256(manifest_bytes).hexdigest()
        if f"sha256:{actual_hex}" != child_digest:
            raise SandboxError(
                f"OCI manifest digest mismatch: got sha256:{actual_hex}, expected {child_digest}"
            )
        media_type = manifest.get("mediaType") or OCI_MANIFEST_MEDIA_TYPE
    elif media_type not in _MANIFEST_TYPES and "layers" not in manifest:
        raise SandboxError(f"unsupported OCI manifest mediaType {media_type!r} for {reference!r}")
    else:
        media_type = media_type or OCI_MANIFEST_MEDIA_TYPE

    config_desc = manifest.get("config")
    layers = manifest.get("layers")
    if not isinstance(config_desc, dict) or not isinstance(layers, list):
        raise SandboxError(f"OCI manifest for {reference!r} missing config or layers")

    digests: list[str] = []
    config_digest = config_desc.get("digest")
    if not isinstance(config_digest, str) or not _SHA256_DIGEST.fullmatch(config_digest):
        raise SandboxError(f"invalid OCI config digest in manifest for {reference!r}")
    digests.append(config_digest)
    for layer in layers:
        if not isinstance(layer, dict):
            raise SandboxError(f"malformed layer entry in OCI manifest for {reference!r}")
        digest = layer.get("digest")
        if not isinstance(digest, str) or not _SHA256_DIGEST.fullmatch(digest):
            raise SandboxError(f"invalid OCI layer digest {digest!r} in manifest for {reference!r}")
        if digest not in digests:
            digests.append(digest)

    with tempfile.TemporaryDirectory(prefix="oci-pull-", dir=target.parent) as tmp:
        tmp_dir = Path(tmp)
        blobs: dict[str, Path] = {}
        for digest in digests:
            blob_file = tmp_dir / digest.removeprefix("sha256:")
            client.fetch_blob(repo, digest, blob_file)
            blobs[digest] = blob_file
        _write_oci_archive(target, manifest_bytes, media_type, blobs)


def pack_oci_directory(layout_dir: Path, target: Path) -> None:
    """Validate an OCI Image Layout directory and pack it into an ``.oci.tar`` at ``target``."""
    layout_file = layout_dir / "oci-layout"
    index_file = layout_dir / "index.json"
    if not layout_file.is_file() or not index_file.is_file():
        raise SandboxError(
            f"{layout_dir} is not an OCI image layout directory (missing oci-layout or index.json)"
        )
    index = json.loads(index_file.read_text())
    manifest_digest, manifest_media_type = _resolve_index_manifest(
        index, lambda d: _read_dir_blob(layout_dir, d)
    )
    manifest_bytes = _read_dir_blob(layout_dir, manifest_digest)
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    blobs: dict[str, Path] = {}
    for digest in _manifest_blob_digests(manifest):
        blob_path = layout_dir / "blobs" / "sha256" / digest.removeprefix("sha256:")
        if not blob_path.is_file():
            raise SandboxError(f"OCI layout {layout_dir} is missing blob {digest}")
        blobs[digest] = blob_path
    _write_oci_archive(target, manifest_bytes, manifest_media_type, blobs)


def _read_dir_blob(layout_dir: Path, digest: str) -> bytes:
    if not _SHA256_DIGEST.fullmatch(digest):
        raise SandboxError(f"invalid OCI blob digest: {digest!r}")
    blob = layout_dir / "blobs" / "sha256" / digest.removeprefix("sha256:")
    if not blob.is_file():
        raise SandboxError(f"OCI layout {layout_dir} is missing blob {digest}")
    return blob.read_bytes()


def _manifest_blob_digests(manifest: Mapping[str, Any]) -> list[str]:
    config_desc = manifest.get("config")
    layers = manifest.get("layers")
    if not isinstance(config_desc, dict) or not isinstance(layers, list):
        raise SandboxError("OCI manifest is missing config or layers")
    digests: list[str] = []
    config_digest = config_desc.get("digest")
    if not isinstance(config_digest, str) or not _SHA256_DIGEST.fullmatch(config_digest):
        raise SandboxError(f"invalid OCI config digest: {config_digest!r}")
    digests.append(config_digest)
    for layer in layers:
        digest = layer.get("digest") if isinstance(layer, dict) else None
        if not isinstance(digest, str) or not _SHA256_DIGEST.fullmatch(digest):
            raise SandboxError(f"invalid OCI layer digest: {digest!r}")
        if digest not in digests:
            digests.append(digest)
    return digests


def _resolve_index_manifest(index: Mapping[str, Any], read_blob) -> tuple[str, str]:
    """Return ``(manifest_digest, media_type)`` for this host from an OCI ``index.json``."""
    manifests = index.get("manifests")
    if not isinstance(manifests, list) or not manifests:
        raise SandboxError("OCI index.json contains no manifests")
    if len(manifests) == 1:
        entry = manifests[0]
        digest = entry.get("digest")
        media_type = entry.get("mediaType") or OCI_MANIFEST_MEDIA_TYPE
    else:
        digest = _select_platform_manifest(index)
        entry = next(m for m in manifests if isinstance(m, dict) and m.get("digest") == digest)
        media_type = entry.get("mediaType") or OCI_MANIFEST_MEDIA_TYPE
    if not isinstance(digest, str) or not _SHA256_DIGEST.fullmatch(digest):
        raise SandboxError(f"invalid digest in OCI index.json: {digest!r}")
    # Follow one level of nested index if needed.
    if media_type in _INDEX_TYPES:
        nested = json.loads(read_blob(digest).decode("utf-8"))
        return _resolve_index_manifest(nested, read_blob)
    return digest, media_type


def validate_oci_archive(path: Path) -> bool:
    """Return True if ``path`` is a valid OCI Image Layout tar archive with all referenced blobs."""
    try:
        with tarfile.open(path, "r:*") as archive:
            names = {member.name.lstrip("./"): member for member in archive.getmembers()}
            if "oci-layout" not in names or "index.json" not in names:
                return False
            index_file = archive.extractfile(names["index.json"])
            if index_file is None:
                return False
            index = json.loads(index_file.read().decode("utf-8"))

            def read_blob(digest: str) -> bytes:
                blob_name = f"blobs/sha256/{digest.removeprefix('sha256:')}"
                member = names.get(blob_name)
                if member is None:
                    raise SandboxError(f"missing blob {digest}")
                handle = archive.extractfile(member)
                if handle is None:
                    raise SandboxError(f"unreadable blob {digest}")
                return handle.read()

            manifest_digest, _ = _resolve_index_manifest(index, read_blob)
            manifest = json.loads(read_blob(manifest_digest).decode("utf-8"))
            for digest in _manifest_blob_digests(manifest):
                if f"blobs/sha256/{digest.removeprefix('sha256:')}" not in names:
                    return False
            return True
    except Exception:
        return False


def _open_layer_tar(blob_bytes: bytes, media_type: str) -> tarfile.TarFile:
    """Open a layer blob (uncompressed, gzip, bzip2, xz, or zstd) as a ``TarFile``."""
    # Check zstd magic bytes (0x28 0xB5 0x2F 0xFD) or media type.
    if blob_bytes[:4] == b"\x28\xb5\x2f\xfd" or media_type.endswith("+zstd"):
        decompressed = _decompress_zstd(blob_bytes)
        return tarfile.open(fileobj=io.BytesIO(decompressed), mode="r:")
    # Gzip magic bytes (0x1F 0x8B): verify cleanly with gzip first.
    if blob_bytes[:2] == b"\x1f\x8b":
        return tarfile.open(fileobj=io.BytesIO(blob_bytes), mode="r:gz")
    return tarfile.open(fileobj=io.BytesIO(blob_bytes), mode="r:*")


def _decompress_zstd(data: bytes) -> bytes:
    if "compression" in sys.stdlib_module_names:
        zstd_mod = ".".join(("compression", "zstd"))
        return importlib.import_module(zstd_mod).decompress(data)
    zstd_bin = shutil.which("zstd")
    if zstd_bin is None:
        raise SandboxError(
            "OCI image has a zstd-compressed layer, which needs zstd on PATH (or Python 3.14+)"
        )
    proc = subprocess.run([zstd_bin, "-d", "-c"], input=data, capture_output=True, check=False)
    if proc.returncode != 0:
        detail = proc.stderr.decode(errors="replace").strip()
        raise SandboxError(f"zstd failed to decompress OCI layer: {detail}")
    return proc.stdout


def _safe_relpath(raw_name: str) -> tuple[str, ...] | None:
    """Normalize a tar member path to clean relative components, or None for root/empty."""
    cleaned = raw_name.lstrip("/")
    parts: list[str] = []
    for part in cleaned.split("/"):
        if not part or part == ".":
            continue
        if part == "..":
            if parts:
                parts.pop()
            else:
                raise SandboxError(f"OCI layer member escapes rootfs: {raw_name!r}")
        else:
            parts.append(part)
    return tuple(parts) if parts else None


def _ensure_dir_writable(path: Path, saved_modes: dict[Path, int]) -> None:
    """Make ``path`` writable by the owner so extraction can modify entries inside it."""
    try:
        mode = stat.S_IMODE(path.lstat().st_mode)
    except OSError:
        return
    if (mode & 0o700) != 0o700:
        saved_modes.setdefault(path, mode)
        with suppress(OSError):
            os.chmod(path, mode | 0o700)


def _remove_path(path: Path) -> None:
    """Remove a file, symlink, or directory tree, handling read-only entries cleanly."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if stat.S_ISDIR(info.st_mode) and not stat.S_ISLNK(info.st_mode):
        with suppress(OSError):
            os.chmod(path, stat.S_IMODE(info.st_mode) | 0o700)
        for child in list(path.iterdir()):
            _remove_path(child)
        path.rmdir()
    else:
        path.unlink(missing_ok=True)


def _resolve_parent_inside_rootfs(
    rootfs: Path, parts: tuple[str, ...], saved_modes: dict[Path, int]
) -> Path:
    """Walk parent components below ``rootfs``, refusing symlink escapes and ensuring dirs exist."""
    current = rootfs
    root_resolved = rootfs.resolve()
    for part in parts[:-1]:
        _ensure_dir_writable(current, saved_modes)
        nxt = current / part
        try:
            info = nxt.lstat()
        except FileNotFoundError:
            nxt.mkdir(mode=0o755)
            current = nxt
            continue
        if stat.S_ISLNK(info.st_mode):
            # Follow intra-rootfs symlinks safely, staying within rootfs.
            target = os.readlink(nxt)
            base = (
                root_resolved / target.lstrip("/") if target.startswith("/") else current / target
            )
            resolved = base.resolve()
            if resolved != root_resolved and root_resolved not in resolved.parents:
                raise SandboxError(
                    f"OCI layer path follows symlink outside rootfs: {'/'.join(parts)!r}"
                )
            resolved.mkdir(parents=True, exist_ok=True)
            current = resolved
        elif stat.S_ISDIR(info.st_mode):
            current = nxt
        else:
            nxt.unlink()
            nxt.mkdir(mode=0o755)
            current = nxt
    _ensure_dir_writable(current, saved_modes)
    return current


def _apply_layer(
    rootfs: Path, blob_bytes: bytes, media_type: str, dir_modes: dict[Path, int]
) -> None:
    """Apply a single OCI tar layer onto ``rootfs`` with OCI whiteout semantics."""
    saved_modes: dict[Path, int] = {}
    with _open_layer_tar(blob_bytes, media_type) as layer:
        members = layer.getmembers()

        # Pass 1: apply whiteouts (.wh..wh..opq and .wh.<name>) before extracting new entries.
        for member in members:
            parts = _safe_relpath(member.name)
            if not parts:
                continue
            leaf = parts[-1]
            if leaf == _OPAQUE_WHITEOUT:
                parent = rootfs.joinpath(*parts[:-1])
                if parent.is_dir() and not parent.is_symlink():
                    _ensure_dir_writable(parent, saved_modes)
                    for child in list(parent.iterdir()):
                        _remove_path(child)
            elif leaf.startswith(_WHITEOUT_PREFIX):
                target_name = leaf.removeprefix(_WHITEOUT_PREFIX)
                parent = rootfs.joinpath(*parts[:-1])
                if parent.is_dir() and not parent.is_symlink():
                    _ensure_dir_writable(parent, saved_modes)
                    _remove_path(parent / target_name)

        # Pass 2: extract non-whiteout entries.
        for member in members:
            parts = _safe_relpath(member.name)
            if not parts:
                continue
            leaf = parts[-1]
            if leaf == _OPAQUE_WHITEOUT or leaf.startswith(_WHITEOUT_PREFIX):
                continue

            parent = _resolve_parent_inside_rootfs(rootfs, parts, saved_modes)
            dest = parent / leaf
            mode = stat.S_IMODE(member.mode)

            if member.isdir():
                if dest.is_symlink() or (dest.exists() and not dest.is_dir()):
                    _remove_path(dest)
                if not dest.exists():
                    dest.mkdir(mode=0o755)
                dir_modes[dest] = mode
                _ensure_dir_writable(dest, saved_modes)
            elif member.issym():
                _remove_path(dest)
                os.symlink(member.linkname, dest)
            elif member.islnk():
                link_parts = _safe_relpath(member.linkname)
                if not link_parts:
                    continue
                link_target = rootfs.joinpath(*link_parts)
                _remove_path(dest)
                if link_target.exists() or link_target.is_symlink():
                    os.link(link_target, dest)
            elif member.isfile():
                _remove_path(dest)
                src = layer.extractfile(member)
                if src is None:
                    continue
                with dest.open("wb") as out:
                    shutil.copyfileobj(src, out, 1024 * 1024)
                # Strip setuid/setgid bits on host; ensure owner read so gofer can read lower layer.
                os.chmod(dest, (mode & 0o777) | 0o400)
            else:
                # Rootless extraction skips device nodes and FIFOs (gVisor mounts /dev itself).
                continue

    for path, orig_mode in saved_modes.items():
        dir_modes.setdefault(path, orig_mode)


def extract_oci(archive_path: Path, rootfs: Path) -> OciImageConfig:
    """Extract an OCI Image Layout archive (``.oci.tar``) into ``rootfs`` and return its config."""
    rootfs.mkdir(parents=True, exist_ok=True)
    dir_modes: dict[Path, int] = {}
    with tarfile.open(archive_path, "r:*") as archive:
        members = {member.name.lstrip("./"): member for member in archive.getmembers()}
        if "index.json" not in members:
            raise SandboxError(
                f"{archive_path} is not a valid OCI image archive (missing index.json)"
            )

        def read_blob(digest: str) -> bytes:
            name = f"blobs/sha256/{digest.removeprefix('sha256:')}"
            member = members.get(name)
            if member is None:
                raise SandboxError(f"OCI archive {archive_path} is missing blob {digest}")
            handle = archive.extractfile(member)
            if handle is None:
                raise SandboxError(f"OCI archive {archive_path} cannot read blob {digest}")
            return handle.read()

        index_handle = archive.extractfile(members["index.json"])
        assert index_handle is not None
        index = json.loads(index_handle.read().decode("utf-8"))
        manifest_digest, _ = _resolve_index_manifest(index, read_blob)
        manifest = json.loads(read_blob(manifest_digest).decode("utf-8"))

        config_digest = manifest["config"]["digest"]
        config_data = json.loads(read_blob(config_digest).decode("utf-8"))
        runtime_cfg = config_data.get("config") or {}
        image_config = OciImageConfig(
            env=tuple(str(item) for item in (runtime_cfg.get("Env") or ())),
            working_dir=runtime_cfg.get("WorkingDir") or None,
            entrypoint=tuple(str(item) for item in (runtime_cfg.get("Entrypoint") or ())),
            cmd=tuple(str(item) for item in (runtime_cfg.get("Cmd") or ())),
            user=runtime_cfg.get("User") or None,
        )

        for layer in manifest.get("layers", ()):
            digest = layer["digest"]
            media_type = layer.get("mediaType") or ""
            _apply_layer(rootfs, read_blob(digest), media_type, dir_modes)

    # Restore directory permissions bottom-up, keeping owner r+x so runsc's gofer can traverse.
    for path in sorted(dir_modes, key=lambda p: len(p.parts), reverse=True):
        if path.is_dir() and not path.is_symlink():
            with suppress(OSError):
                os.chmod(path, (dir_modes[path] & 0o777) | 0o500)
    with suppress(OSError):
        os.chmod(rootfs, 0o755)
    return image_config


class OciImages:
    """OCI archives (``.oci.tar``), pulled from OCI registries or local OCI layouts."""

    name = "OCI image"
    suffix = ".oci.tar"

    def __init__(
        self,
        *,
        provider: str = "gvisor",
        sif_hint: str = ": give it images='sif' for SIF images",
        enroot_hint: str = ": give it images='enroot' for squashfs images",
        scheme: str = "https",
    ) -> None:
        self.provider = provider
        self.sif_hint = sif_hint
        self.enroot_hint = enroot_hint
        self.scheme = scheme

    @property
    def tool(self) -> str:
        return "hpc-sandbox-oci"

    def is_local(self, reference: str) -> bool:
        if _is_oci_dir_ref(reference):
            return False  # packed via pull() into a cached .oci.tar
        return _is_oci_archive_ref(reference)

    def check(self, reference: str) -> None:
        if _is_oci_dir_ref(reference):
            path = _oci_dir_path(reference)
            if not (path / "oci-layout").is_file() or not (path / "index.json").is_file():
                raise ValueError(
                    f"{reference!r} is not an OCI image layout directory "
                    "(missing oci-layout or index.json)"
                )
            return
        if self.is_local(reference):
            path = _archive_path(reference)
            if path.suffix == ".sif" or is_sif(path):
                raise ValueError(
                    f"{reference!r} is a SIF image; the {self.provider} provider with "
                    f"images='oci' runs OCI images{self.sif_hint}"
                )
            if path.suffix in SQUASHFS_SUFFIXES or file_magic(path, 0, 4) == SQUASHFS_MAGIC:
                raise ValueError(
                    f"{reference!r} is a squashfs image; the {self.provider} provider with "
                    f"images='oci' runs OCI images{self.enroot_hint}"
                )
            return
        stripped = DIGEST.sub("", reference)
        if stripped.endswith(".sif"):
            raise ValueError(
                f"{reference!r} is a SIF image; the {self.provider} provider with "
                f"images='oci' runs OCI images{self.sif_hint}"
            )
        if stripped.endswith(SQUASHFS_SUFFIXES):
            raise ValueError(
                f"{reference!r} is a squashfs image; the {self.provider} provider with "
                f"images='oci' runs OCI images{self.enroot_hint}"
            )
        if "://" in reference and not reference.startswith("docker://"):
            scheme = reference.split("://", 1)[0]
            if reference.startswith(_UNSUPPORTED_SCHEMES) or scheme != "docker":
                raise ValueError(
                    f"OCI image loader cannot pull {scheme}:// references: {reference!r}"
                )
        parse_registry_reference(reference)

    def pull_uri(self, reference: str) -> str:
        if _is_oci_dir_ref(reference):
            layout_dir = _oci_dir_path(reference)
            index_file = layout_dir / "index.json"
            tag = (
                hashlib.sha256(index_file.read_bytes()).hexdigest()
                if index_file.is_file()
                else "missing"
            )
            return f"oci:{layout_dir}@{tag}"
        registry, repo, ref = parse_registry_reference(reference)
        sep = "@" if ref.startswith("sha256:") else ":"
        return f"docker://{registry}/{repo}{sep}{ref}"

    async def validate(self, path: Path) -> bool:
        return await asyncio.to_thread(validate_oci_archive, path)

    async def pull(self, uri: str, target: Path, *, timeout_s: float) -> ProcessResult:
        source = uri
        if source.startswith(_OCI_DIR_PREFIX) and "@" in source:
            source = source.rsplit("@", 1)[0]
        try:
            await asyncio.to_thread(
                pull_oci_image, source, target, timeout_s=timeout_s, scheme=self.scheme
            )
        except TimeoutError as exc:
            return ProcessResult(
                returncode=-1, stdout=b"", stderr=str(exc).encode(), timed_out=True
            )
        except Exception as exc:
            return ProcessResult(returncode=1, stdout=b"", stderr=str(exc).encode())
        return ProcessResult(returncode=0, stdout=b"", stderr=b"")


__all__ = [
    "OCI_INDEX_MEDIA_TYPE",
    "OCI_LAYOUT_CONTENT",
    "OCI_MANIFEST_MEDIA_TYPE",
    "OciImageConfig",
    "OciImages",
    "extract_oci",
    "host_platform",
    "oci_environment",
    "pack_oci_directory",
    "parse_registry_reference",
    "pull_oci_image",
    "validate_oci_archive",
]
