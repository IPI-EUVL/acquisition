"""Exercise artifact validation before any packaging or remote operation."""

import hashlib
import json
from pathlib import Path
import shutil
import subprocess

import pytest


POWERSHELL = shutil.which("pwsh") or shutil.which("powershell")
pytestmark = pytest.mark.skipif(POWERSHELL is None, reason="PowerShell is required")
RUNTIME_LIBRARIES = (
    "libaec.so.0",
    "libhdf5_serial.so.103",
    "libhdf5_serial_hl.so.100",
    "libsz.so.2",
)


def _write_manifest(root: Path) -> None:
    paths = sorted(path for path in root.rglob("*") if path.is_file() and path.name != "SHA256SUMS")
    (root / "SHA256SUMS").write_text(
        "".join(f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.relative_to(root).as_posix()}\n" for path in paths),
        encoding="utf-8",
    )


def _runtime_fixture(tmp_path: Path, profile: str = "cp312") -> tuple[Path, Path]:
    project = tmp_path / "pitaya"
    (project / "scripts").mkdir(parents=True)
    (project / "deploy").mkdir()
    repository = Path(__file__).parents[1]
    script = project / "scripts" / "deploy_red_pitaya.ps1"
    shutil.copyfile(repository / "scripts" / "deploy_red_pitaya.ps1", script)
    shutil.copyfile(repository / "deploy" / "euv-acquisition.service", project / "deploy" / "euv-acquisition.service")
    root = project / "vendor" / "armv7"
    if profile == "cp312":
        root /= "cp312"
    (root / "hdf5-runtime").mkdir(parents=True)
    h5py_version = "3.16.0" if profile == "cp312" else "3.11.0"
    wheel = f"h5py-{h5py_version}-{profile}-{profile}-linux_armv7l.whl"
    metadata = {
        "schema_version": 1,
        "profile": profile,
        "architecture": "armv7l",
        "python_version": "3.12" if profile == "cp312" else "3.10",
        "numpy_version": "2.4.1" if profile == "cp312" else "2.2.5",
        "h5py_version": h5py_version,
        "hdf5_version": "1.10.10" if profile == "cp312" else "1.10.7",
        "h5py_wheel": wheel,
    }
    (root / "runtime.json").write_text(json.dumps(metadata), encoding="utf-8")
    (root / wheel).write_bytes(b"artifact-validation fixture, not an installable wheel")
    for name in RUNTIME_LIBRARIES:
        (root / "hdf5-runtime" / name).write_bytes(name.encode())
    _write_manifest(root)
    return script, root


def _validate(script: Path, profile: str = "cp312") -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [POWERSHELL, "-NoProfile", "-NonInteractive", "-File", str(script), "-RuntimeProfile", profile, "-ValidateArtifactsOnly"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


@pytest.mark.parametrize("profile", ["cp310", "cp312"])
def test_deployment_validates_complete_runtime_without_source_dependencies(tmp_path: Path, profile: str) -> None:
    script, _ = _runtime_fixture(tmp_path, profile)
    result = _validate(script, profile)
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"Runtime artifacts verified: {profile}" in result.stdout


def test_deployment_rejects_tampered_native_library(tmp_path: Path) -> None:
    script, root = _runtime_fixture(tmp_path)
    (root / "hdf5-runtime" / "libaec.so.0").write_bytes(b"changed after validation")
    result = _validate(script)
    assert result.returncode != 0
    assert "Runtime artifact checksum mismatch" in result.stderr


def test_deployment_requires_checksum_coverage_for_every_runtime_input(tmp_path: Path) -> None:
    script, root = _runtime_fixture(tmp_path)
    manifest = root / "SHA256SUMS"
    manifest.write_text("".join(line for line in manifest.read_text().splitlines(keepends=True) if not line.endswith("  runtime.json\n")))
    result = _validate(script)
    assert result.returncode != 0
    assert "Runtime manifest does not cover required artifact: runtime.json" in result.stderr


def test_deployment_rejects_wrong_python_abi_even_with_matching_checksums(tmp_path: Path) -> None:
    script, root = _runtime_fixture(tmp_path)
    metadata_path = root / "runtime.json"
    metadata = json.loads(metadata_path.read_text())
    metadata["python_version"] = "3.10"
    metadata_path.write_text(json.dumps(metadata))
    _write_manifest(root)
    result = _validate(script)
    assert result.returncode != 0
    assert "must target Python 3.12" in result.stderr


def test_deployment_rejects_manifest_path_traversal(tmp_path: Path) -> None:
    script, root = _runtime_fixture(tmp_path)
    manifest = root / "SHA256SUMS"
    manifest.write_text(manifest.read_text() + "0" * 64 + "  ../outside\n")
    result = _validate(script)
    assert result.returncode != 0
    assert "Unsafe runtime artifact path" in result.stderr


def test_deployment_rejects_duplicate_manifest_paths(tmp_path: Path) -> None:
    script, root = _runtime_fixture(tmp_path)
    manifest = root / "SHA256SUMS"
    content = manifest.read_text()
    manifest.write_text(content + content.splitlines(keepends=True)[0])
    result = _validate(script)
    assert result.returncode != 0
    assert "Duplicate runtime artifact path" in result.stderr
