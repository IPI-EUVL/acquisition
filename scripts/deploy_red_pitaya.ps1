[CmdletBinding()]
param(
    [string]$Target = "euvl-red-pitaya",
    [string]$Python = "python",
    [ValidateSet("cp310", "cp312")]
    [string]$RuntimeProfile = "cp312",
    [switch]$ValidateArtifactsOnly,
    [switch]$RestartService,
    [switch]$ConfirmInstrumentIdle
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$workspaceRoot = Split-Path $projectRoot -Parent
$ecsSource = Join-Path $workspaceRoot "ecs"
$mtEventsSource = Join-Path $workspaceRoot "mt_events"
$segmentBytesSource = Join-Path $workspaceRoot "segment_bytes"
$artifactRoot = Join-Path $projectRoot "vendor\armv7"
if ($RuntimeProfile -eq "cp312") {
    $artifactRoot = Join-Path $artifactRoot "cp312"
}
$serviceUnit = Join-Path $projectRoot "deploy\euv-acquisition.service"
$temporaryRoot = Join-Path ([IO.Path]::GetTempPath()) ("euv-acquisition-deploy-" + [guid]::NewGuid().ToString("N"))
$wheelRoot = Join-Path $temporaryRoot "wheel"
$bundleRoot = Join-Path $temporaryRoot "bundle"
$bundleArchive = Join-Path $temporaryRoot "bundle.tar.gz"
$remoteToken = [guid]::NewGuid().ToString("N").Substring(0, 12)
$remoteArchive = "/tmp/euv-acquisition-$remoteToken.tar.gz"
$remoteStage = "/tmp/euv-acquisition-$remoteToken"
$remoteArchiveUploaded = $false

function Assert-LastExitCode {
    param([string]$Operation)

    if ($LASTEXITCODE -ne 0) {
        throw "$Operation failed with exit code $LASTEXITCODE."
    }
}

function Get-SingleFile {
    param(
        [string]$Path,
        [string]$Filter,
        [string]$Description
    )

    $matches = @(Get-ChildItem -Path $Path -Filter $Filter -File)
    if ($matches.Count -ne 1) {
        throw "Expected one $Description matching '$Filter' in '$Path'; found $($matches.Count)."
    }
    return $matches[0]
}

function Get-LowerSha256 {
    param([string]$Path)

    return (Get-FileHash -Path $Path -Algorithm SHA256).Hash.ToLowerInvariant()
}

function Assert-RuntimeManifest {
    param(
        [string]$Root,
        [string[]]$RequiredFiles
    )

    $manifestPath = Join-Path $Root "SHA256SUMS"
    if (-not (Test-Path -LiteralPath $manifestPath -PathType Leaf)) {
        throw "Runtime checksum manifest is missing: $manifestPath"
    }
    $seen = [Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
    foreach ($line in [IO.File]::ReadAllLines($manifestPath)) {
        if ($line -notmatch '^([a-fA-F0-9]{64})  ([A-Za-z0-9_.+/-]+)$') {
            throw "Invalid runtime checksum manifest line: $line"
        }
        $expectedHash = $Matches[1]
        $relativePath = $Matches[2]
        if ($relativePath.StartsWith('/') -or ($relativePath.Split('/') | Where-Object { $_ -in @('', '.', '..') })) {
            throw "Unsafe runtime artifact path: $relativePath"
        }
        if (-not $seen.Add($relativePath)) {
            throw "Duplicate runtime artifact path: $relativePath"
        }
        $artifactPath = Join-Path $Root $relativePath
        if (-not (Test-Path -LiteralPath $artifactPath -PathType Leaf)) {
            throw "Runtime artifact is missing: $relativePath"
        }
        if ((Get-LowerSha256 -Path $artifactPath) -ne $expectedHash.ToLowerInvariant()) {
            throw "Runtime artifact checksum mismatch: $relativePath"
        }
    }
    foreach ($relativePath in $RequiredFiles) {
        if (-not $seen.Contains($relativePath)) {
            throw "Runtime manifest does not cover required artifact: $relativePath"
        }
    }
}

function Write-Utf8LfText {
    param(
        [string]$Path,
        [string]$Text
    )

    $normalized = $Text.Replace("`r`n", "`n").Replace("`r", "`n")
    [IO.File]::WriteAllText($Path, $normalized, [Text.UTF8Encoding]::new($false))
}

function Write-Utf8LfLines {
    param(
        [string]$Path,
        [string[]]$Lines
    )

    Write-Utf8LfText $Path (($Lines -join "`n") + "`n")
}

if ($Target -notmatch '^[A-Za-z0-9_.@-]+$') {
    throw "Target must be an SSH host or alias containing only letters, digits, '.', '_', '@', or '-'."
}
if ($RestartService -and -not $ConfirmInstrumentIdle) {
    throw "RestartService requires ConfirmInstrumentIdle after verifying that no exposure or diagnostic capture is active."
}
if (-not (Test-Path $serviceUnit -PathType Leaf)) {
    throw "Systemd unit does not exist: $serviceUnit"
}
if (-not (Test-Path $artifactRoot -PathType Container)) {
    throw "ARMv7 artifact directory does not exist: $artifactRoot"
}
$runtimeMetadataPath = Join-Path $artifactRoot "runtime.json"
if (-not (Test-Path -LiteralPath $runtimeMetadataPath -PathType Leaf)) {
    throw "Runtime metadata is missing: $runtimeMetadataPath"
}
$runtime = Get-Content -LiteralPath $runtimeMetadataPath -Raw | ConvertFrom-Json
$expectedFields = @("schema_version", "profile", "architecture", "python_version", "numpy_version", "h5py_version", "hdf5_version", "h5py_wheel")
$actualFields = @($runtime.PSObject.Properties.Name)
if (@(Compare-Object ($expectedFields | Sort-Object) ($actualFields | Sort-Object)).Count -ne 0) {
    throw "Runtime metadata contains missing or unknown fields."
}
if ($runtime.schema_version -ne 1 -or $runtime.profile -ne $RuntimeProfile -or $runtime.architecture -ne "armv7l") {
    throw "Runtime metadata does not match the requested ARMv7 profile."
}
$expectedPython = if ($RuntimeProfile -eq "cp312") { "3.12" } else { "3.10" }
if ($runtime.python_version -ne $expectedPython) {
    throw "Runtime profile $RuntimeProfile must target Python $expectedPython."
}
foreach ($field in @("numpy_version", "h5py_version", "hdf5_version")) {
    if ($runtime.$field -notmatch '^\d+\.\d+\.\d+$') {
        throw "Invalid runtime version in field '$field'."
    }
}
$expectedWheel = "h5py-$($runtime.h5py_version)-$RuntimeProfile-$RuntimeProfile-linux_armv7l.whl"
if ($runtime.h5py_wheel -ne $expectedWheel) {
    throw "Runtime wheel name does not match its version, Python ABI, and architecture."
}
$h5pyWheel = Get-SingleFile $artifactRoot $expectedWheel "h5py wheel"
$runtimeRoot = Join-Path $artifactRoot "hdf5-runtime"
$runtimeNames = @(
    "libaec.so.0",
    "libhdf5_serial.so.103",
    "libhdf5_serial_hl.so.100",
    "libsz.so.2"
)
foreach ($runtimeName in $runtimeNames) {
    $runtimePath = Join-Path $runtimeRoot $runtimeName
    if (-not (Test-Path $runtimePath -PathType Leaf)) {
        throw "Required HDF5 runtime library does not exist: $runtimePath"
    }
}

Assert-RuntimeManifest -Root $artifactRoot -RequiredFiles (@("runtime.json", $h5pyWheel.Name) + @($runtimeNames | ForEach-Object { "hdf5-runtime/$_" }))
if ($ValidateArtifactsOnly) {
    Write-Output "Runtime artifacts verified: $RuntimeProfile (Python $($runtime.python_version), NumPy $($runtime.numpy_version), h5py $($runtime.h5py_version), HDF5 $($runtime.hdf5_version))."
    return
}
foreach ($sourcePath in @($ecsSource, $mtEventsSource, $segmentBytesSource)) {
    if (-not (Test-Path (Join-Path $sourcePath "pyproject.toml") -PathType Leaf)) {
        throw "Required workspace dependency source does not exist: $sourcePath"
    }
}

New-Item -ItemType Directory -Path $wheelRoot, $bundleRoot | Out-Null
try {
    Write-Output "Building the application wheel..."
    & $Python -m pip wheel --no-cache-dir --no-deps --wheel-dir $wheelRoot $projectRoot $ecsSource $mtEventsSource $segmentBytesSource
    Assert-LastExitCode "Release wheel build"
    $applicationWheel = Get-SingleFile $wheelRoot "ipi_euv_acquisition-*.whl" "application wheel"
    $ecsWheel = Get-SingleFile $wheelRoot "ipi_ecs-*.whl" "ECS wheel"
    $mtEventsWheel = Get-SingleFile $wheelRoot "mt_events-*.whl" "mt-events wheel"
    $segmentBytesWheel = Get-SingleFile $wheelRoot "segment_bytes-*.whl" "segment-bytes wheel"
    if ($applicationWheel.Name -notmatch '^ipi_euv_acquisition-(?<Version>.+)-py3-none-any\.whl$') {
        throw "Unexpected application wheel name: $($applicationWheel.Name)"
    }

    $applicationVersion = $Matches.Version
    $applicationHash = Get-LowerSha256 -Path $applicationWheel.FullName
    Copy-Item $applicationWheel.FullName $bundleRoot
    Copy-Item $ecsWheel.FullName $bundleRoot
    Copy-Item $mtEventsWheel.FullName $bundleRoot
    Copy-Item $segmentBytesWheel.FullName $bundleRoot
    Copy-Item $h5pyWheel.FullName $bundleRoot
    Write-Utf8LfText (Join-Path $bundleRoot "runtime.json") ([IO.File]::ReadAllText($runtimeMetadataPath))
    Write-Utf8LfText (Join-Path $bundleRoot "RUNTIME-SHA256SUMS") ([IO.File]::ReadAllText((Join-Path $artifactRoot "SHA256SUMS")))
    Write-Utf8LfText (Join-Path $bundleRoot "euv-acquisition.service") ([IO.File]::ReadAllText($serviceUnit))
    $bundleRuntimeRoot = Join-Path $bundleRoot "lib"
    New-Item -ItemType Directory -Path $bundleRuntimeRoot | Out-Null
    foreach ($runtimeName in $runtimeNames) {
        Copy-Item (Join-Path $runtimeRoot $runtimeName) $bundleRuntimeRoot
    }

    # Identity covers every payload input, not just the acquisition wheel.
    $payloadLines = @(
        Get-ChildItem $bundleRoot -Recurse -File | Sort-Object FullName | ForEach-Object {
            $relativePath = $_.FullName.Substring($bundleRoot.Length + 1).Replace('\', '/')
            "$(Get-LowerSha256 -Path $_.FullName)  $relativePath"
        }
    )
    $payloadBytes = [Text.Encoding]::UTF8.GetBytes(($payloadLines -join "`n") + "`n")
    $hasher = [Security.Cryptography.SHA256]::Create()
    try {
        $payloadHash = ([BitConverter]::ToString($hasher.ComputeHash($payloadBytes))).Replace('-', '').ToLowerInvariant()
    } finally {
        $hasher.Dispose()
    }
    $releaseId = "$applicationVersion-$RuntimeProfile-$($payloadHash.Substring(0, 12))"
    if ($releaseId -notmatch '^[A-Za-z0-9._+-]+$') {
        throw "Generated release ID contains unsupported characters: $releaseId"
    }

    $releaseMetadata = @(
        "release_id=$releaseId",
        "application_version=$applicationVersion",
        "application_sha256=$applicationHash",
        "runtime_profile=$RuntimeProfile",
        "payload_sha256=$payloadHash",
        "python_version=$($runtime.python_version)",
        "numpy_version=$($runtime.numpy_version)",
        "h5py_version=$($runtime.h5py_version)",
        "hdf5_version=$($runtime.hdf5_version)",
        "ipi_ecs_sha256=$(Get-LowerSha256 -Path $ecsWheel.FullName)",
        "mt_events_sha256=$(Get-LowerSha256 -Path $mtEventsWheel.FullName)",
        "segment_bytes_sha256=$(Get-LowerSha256 -Path $segmentBytesWheel.FullName)",
        "h5py_sha256=$(Get-LowerSha256 -Path $h5pyWheel.FullName)"
    )
    $releasePath = Join-Path $bundleRoot "RELEASE"
    Write-Utf8LfLines -Path $releasePath -Lines $releaseMetadata

    $checksumLines = @(
        Get-ChildItem $bundleRoot -Recurse -File |
            Sort-Object FullName |
            ForEach-Object {
                $filePath = $_.FullName
                $relativePath = $filePath.Substring($bundleRoot.Length + 1).Replace('\', '/')
                "$(Get-LowerSha256 -Path $filePath)  $relativePath"
            }
    )
    $checksumPath = Join-Path $bundleRoot "SHA256SUMS"
    Write-Utf8LfLines -Path $checksumPath -Lines $checksumLines

    foreach ($linuxTextPath in @($releasePath, $checksumPath, (Join-Path $bundleRoot "euv-acquisition.service"))) {
        if ([Array]::IndexOf([IO.File]::ReadAllBytes($linuxTextPath), [byte]13) -ge 0) {
            throw "Linux deployment text contains a carriage return: $linuxTextPath"
        }
    }
    foreach ($checksumLine in $checksumLines) {
        $expectedHash, $relativePath = $checksumLine -split '  ', 2
        $localPath = Join-Path $bundleRoot $relativePath
        $actualHash = Get-LowerSha256 -Path $localPath
        if ($actualHash -ne $expectedHash) {
            throw "Local bundle checksum mismatch for $relativePath."
        }
    }
    $bundleManifestHash = Get-LowerSha256 -Path $checksumPath

    Write-Output "Packaging release $releaseId..."
    & tar.exe -czf $bundleArchive -C $bundleRoot .
    Assert-LastExitCode "Deployment bundle creation"

    Write-Output "Checking SSH access to $Target..."
    & ssh.exe -o BatchMode=yes -o ConnectionAttempts=1 -o ConnectTimeout=10 $Target true
    Assert-LastExitCode "SSH preflight"

    Write-Output "Uploading release $releaseId..."
    & scp.exe $bundleArchive "${Target}:$remoteArchive"
    Assert-LastExitCode "Deployment bundle upload"
    $remoteArchiveUploaded = $true

    $activation = if ($RestartService) { "restart" } else { "defer" }
    $remoteScript = @'
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
    echo "Deployment requires an SSH account with root privileges." >&2
    exit 1
fi

archive=$1
stage=$2
release_id=$3
bundle_manifest_sha256=$4
activation=$5
application_root=/opt/euv-acquisition
releases_root=$application_root/releases
release_path=$releases_root/$release_id
current_link=$application_root/current
unit_name=euv-acquisition.service
temporary_release=$releases_root/.$release_id.tmp.$$

cleanup() {
    rm -rf -- "$stage" "$temporary_release"
    rm -f -- "$archive"
}
trap cleanup EXIT

install -d -m 0700 "$stage"
tar -xzf "$archive" -C "$stage"
cd "$stage"
printf '%s  %s\n' "$bundle_manifest_sha256" SHA256SUMS | sha256sum --check
sha256sum --check SHA256SUMS

# Fail on image/ABI mismatch before installing any release packages.
PYTHONPATH=/opt/redpitaya/lib/python /usr/bin/python3 - <<'PY'
import json
import pathlib
import platform
import sys
import numpy as np
import rp
import _rp_py

runtime = json.loads(pathlib.Path('runtime.json').read_text())
expected_python = tuple(int(part) for part in runtime['python_version'].split('.'))
assert sys.version_info[:2] == expected_python, (sys.version, runtime)
assert platform.machine() == runtime['architecture'], platform.machine()
assert np.__version__ == runtime['numpy_version'], np.__version__
assert pathlib.Path(rp.__file__).resolve().is_relative_to('/opt/redpitaya/lib/python')
assert pathlib.Path(_rp_py.__file__).resolve().is_relative_to('/opt/redpitaya/lib/python')
print('image_preflight_ok')
PY

grep -Fqx 'Environment="EUV_CAPTURE_MODE=legacy-single-shot"' euv-acquisition.service
grep -Fq -- '--capture-queue-capacity 32' euv-acquisition.service
grep -Fq -- '--persistence-queue-capacity 8 --control-queue-capacity 512 --pipeline-startup-timeout-seconds 20 --pipeline-drain-timeout-seconds 10' euv-acquisition.service
grep -Fq -- '--capture-cpu 1 --capture-realtime-priority 20' euv-acquisition.service
grep -Fq -- '--capture-process-startup-timeout-seconds 15 --capture-process-shutdown-timeout-seconds 2' euv-acquisition.service
grep -Fqx 'CPUAffinity=0' euv-acquisition.service
grep -Fqx 'LimitRTPRIO=20' euv-acquisition.service
grep -Fqx 'RestrictRealtime=no' euv-acquisition.service
grep -Fqx 'KillMode=mixed' euv-acquisition.service
systemd-analyze verify "$stage/euv-acquisition.service"

install -d -m 0755 "$releases_root"
if [ -e "$release_path" ]; then
    if [ ! -f "$release_path/.bundle-sha256" ] || [ "$(cat "$release_path/.bundle-sha256")" != "$bundle_manifest_sha256" ]; then
        echo "Release path already exists with different contents: $release_path" >&2
        exit 1
    fi
    echo "Reusing verified release $release_id."
else
    install -d -m 0755 "$temporary_release/python" "$temporary_release/lib"
    application_wheel=$(find "$stage" -maxdepth 1 -type f -name 'ipi_euv_acquisition-*.whl' -print -quit)
    ecs_wheel=$(find "$stage" -maxdepth 1 -type f -name 'ipi_ecs-*.whl' -print -quit)
    mt_events_wheel=$(find "$stage" -maxdepth 1 -type f -name 'mt_events-*.whl' -print -quit)
    segment_bytes_wheel=$(find "$stage" -maxdepth 1 -type f -name 'segment_bytes-*.whl' -print -quit)
    h5py_wheel="$stage/$(/usr/bin/python3 -c 'import json; print(json.load(open("runtime.json"))["h5py_wheel"])')"
    test -n "$application_wheel"
    test -n "$ecs_wheel"
    test -n "$mt_events_wheel"
    test -n "$segment_bytes_wheel"
    test -f "$h5py_wheel"
    /usr/bin/python3 -m pip install --no-index --no-deps --target "$temporary_release/python" "$application_wheel" "$ecs_wheel" "$mt_events_wheel" "$segment_bytes_wheel" "$h5py_wheel"
    install -m 0644 "$stage"/lib/*.so.* "$temporary_release/lib/"

    RELEASE_PYTHON_ROOT="$temporary_release/python" \
    RUNTIME_METADATA="$stage/runtime.json" \
    PYTHONPATH="$temporary_release/python:/opt/redpitaya/lib/python" \
    LD_LIBRARY_PATH="$temporary_release/lib" \
    /usr/bin/python3 - <<'PY'
import os
import json
import pathlib
import sys
import tempfile

import h5py
import numpy as np
import rp
import _rp_py
import segment_bytes
from euv_acquisition import red_pitaya_service
from euv_acquisition.simulator_controls import SimulatorFaultControls
from ipi_ecs.core.tcp import TCPClientSocket
from ipi_ecs.dds.client import DDSClient
from ipi_ecs.logging.client import LogClient

release_python_root = pathlib.Path(os.environ["RELEASE_PYTHON_ROOT"]).resolve()
runtime = json.loads(pathlib.Path(os.environ["RUNTIME_METADATA"]).read_text())
assert sys.version_info[:2] == tuple(int(part) for part in runtime["python_version"].split('.')), sys.version
assert np.__version__ == runtime["numpy_version"], np.__version__
assert h5py.__version__ == runtime["h5py_version"], h5py.__version__
assert h5py.version.hdf5_version == runtime["hdf5_version"], h5py.version.hdf5_version
assert pathlib.Path(h5py.__file__).resolve().is_relative_to(release_python_root)
assert pathlib.Path(rp.__file__).resolve().is_relative_to("/opt/redpitaya/lib/python")
assert pathlib.Path(_rp_py.__file__).resolve().is_relative_to("/opt/redpitaya/lib/python")
assert pathlib.Path(segment_bytes.__file__).resolve().is_relative_to(release_python_root)
required_legacy_symbols = {
    "RP_CH_1",
    "RP_DEC_1",
    "RP_OK",
    "RP_TRIG_SRC_EXT_PE",
    "RP_TRIG_STATE_TRIGGERED",
    "fBuffer",
    "rp_AcqGetBufferFillState",
    "rp_AcqGetDataV",
    "rp_AcqGetTriggerState",
    "rp_AcqGetWritePointerAtTrig",
    "rp_AcqReset",
    "rp_AcqSetDecimation",
    "rp_AcqSetTriggerDelay",
    "rp_AcqSetTriggerSrc",
    "rp_AcqStart",
    "rp_Init",
    "rp_Release",
}
missing_legacy_symbols = sorted(name for name in required_legacy_symbols if not hasattr(rp, name))
assert not missing_legacy_symbols, missing_legacy_symbols
with tempfile.TemporaryDirectory(prefix="euv-acquisition-config-") as spool:
    args = red_pitaya_service._parse_args([
        "--spool", spool,
        "--capture-mode", "legacy-single-shot",
        "--capture-queue-capacity", "32",
        "--persistence-queue-capacity", "8",
        "--control-queue-capacity", "512",
        "--pipeline-startup-timeout-seconds", "20",
        "--pipeline-drain-timeout-seconds", "10",
    ])
    server = red_pitaya_service._build_server(args)
    assert server.engine.source.state == "stopped"
    assert server.engine.source.requested_capture_mode == "legacy-single-shot"
    assert server.engine.source.process_config.cpu == 1
    assert server.engine.source.process_config.realtime_priority == 20
    assert server.engine.source.process_config.startup_timeout_seconds == 15.0
    assert server.engine.source.process_config.shutdown_timeout_seconds == 2.0
    assert server.config.capture_queue_capacity == 32
    assert server.config.persistence_queue_capacity == 8
    assert server.config.control_queue_capacity == 512
    assert server.config.pipeline_startup_timeout_seconds == 20.0
    assert server.config.pipeline_drain_timeout_seconds == 10.0
assert SimulatorFaultControls().status_value()["pll_locked"] is True
assert TCPClientSocket is not None
assert DDSClient is not None
assert LogClient is not None

expected = np.arange(12, dtype=np.float32).reshape(3, 4)
with tempfile.TemporaryDirectory(prefix="euv-acquisition-deploy-") as directory:
    path = pathlib.Path(directory) / "preflight.h5"
    with h5py.File(path, "w") as output:
        output.create_dataset("samples", data=expected, compression="gzip")
    with h5py.File(path, "r") as source:
        np.testing.assert_array_equal(source["samples"][:], expected)
print("release_preflight_ok")
PY

cat > "$stage/capture_process_preflight.py" <<'PY'
from __future__ import annotations

import time
from functools import partial

from euv_acquisition.models import CaptureConfig
from euv_acquisition.sources.isolated import CaptureProcessConfig, IsolatedPulseSource
from euv_acquisition.sources.simulated import SimulatedPulseConfig, SimulatedPulseSource


def main() -> None:
    capture_config = CaptureConfig()
    source = IsolatedPulseSource(
        partial(
            SimulatedPulseSource,
            capture_config,
            SimulatedPulseConfig(trigger_rate_hz=96.0),
        ),
        capture_config,
        requested_capture_mode="simulated",
        process_config=CaptureProcessConfig(
            cpu=1,
            realtime_priority=20,
            startup_timeout_seconds=15.0,
            shutdown_timeout_seconds=2.0,
        ),
    )
    source.open()
    try:
        assert source.worker_cpu == 1, source.worker_cpu
        assert source.worker_scheduler == "fifo", source.worker_scheduler
        assert source.worker_realtime_priority == 20, source.worker_realtime_priority
        deadline = time.monotonic() + 2.0
        pulse = None
        while pulse is None and time.monotonic() < deadline:
            pulse = source.capture()
            if pulse is None:
                time.sleep(0.001)
        assert pulse is not None
    finally:
        source.close()
    for queued_pulse in source.drain_captured():
        assert len(queued_pulse.samples_v) == capture_config.window_samples
    print("capture_process_preflight_ok")


if __name__ == "__main__":
    main()
PY
RELEASE_PYTHON_ROOT="$temporary_release/python" \
PYTHONPATH="$temporary_release/python:/opt/redpitaya/lib/python" \
LD_LIBRARY_PATH="$temporary_release/lib" \
taskset -c 0 /usr/bin/python3 "$stage/capture_process_preflight.py"
rm -f "$stage/capture_process_preflight.py"

    printf '%s\n' "$bundle_manifest_sha256" > "$temporary_release/.bundle-sha256"
    cp "$stage/RELEASE" "$temporary_release/RELEASE"
    cp "$stage/runtime.json" "$temporary_release/runtime.json"
    find "$temporary_release" -type f -exec chmod a-w {} +
    find "$temporary_release" -type d -exec chmod 0555 {} +
    mv "$temporary_release" "$release_path"
fi

previous_release=
if [ -L "$current_link" ]; then
    previous_release=$(readlink -f "$current_link")
fi
previous_unit="$stage/$unit_name.previous"
had_previous_unit=false
if [ -f "/etc/systemd/system/$unit_name" ]; then
    cp -p "/etc/systemd/system/$unit_name" "$previous_unit"
    had_previous_unit=true
fi
temporary_link=$application_root/.current.$$.tmp
ln -s "$release_path" "$temporary_link"
mv -Tf "$temporary_link" "$current_link"
install -m 0644 "$stage/euv-acquisition.service" "/etc/systemd/system/$unit_name"
systemctl daemon-reload
systemctl enable "$unit_name" >/dev/null

service_ready() {
    local previous_pid=0
    local stable_checks=0
    local pid=0
    local attempt
    for attempt in {1..20}; do
        pid=$(systemctl show "$unit_name" -p MainPID --value)
        if systemctl is-active --quiet "$unit_name" && [ "${pid:-0}" -gt 0 ] &&
            /usr/bin/python3 - "$pid" <<'PY'
import os
import pathlib
import sys

# Inspect ownership instead of occupying the service's sole controller slot.
pid = int(sys.argv[1])
try:
    sockets = set()
    for descriptor in pathlib.Path(f'/proc/{pid}/fd').iterdir():
        try:
            sockets.add(os.readlink(descriptor))
        except FileNotFoundError:
            pass
    listening = set()
    for table in ('/proc/net/tcp', '/proc/net/tcp6'):
        path = pathlib.Path(table)
        if not path.exists():
            continue
        for line in path.read_text().splitlines()[1:]:
            fields = line.split()
            if fields[3] == '0A' and f'socket:[{fields[9]}]' in sockets:
                listening.add(int(fields[1].rsplit(':', 1)[1], 16))
    sys.exit(0 if {11760, 11761}.issubset(listening) else 1)
except (FileNotFoundError, ProcessLookupError):
    sys.exit(1)
PY
        then
            if [ "$pid" = "$previous_pid" ]; then
                stable_checks=$((stable_checks + 1))
            else
                stable_checks=1
            fi
            if [ "$stable_checks" -ge 3 ]; then
                echo "service_readiness_ok pid=$pid"
                return 0
            fi
        else
            stable_checks=0
        fi
        previous_pid=$pid
        sleep 1
    done
    echo "Service did not retain both acquisition listeners under a stable MainPID." >&2
    return 1
}

if [ "$activation" = restart ]; then
    if ! systemctl restart "$unit_name" || ! service_ready; then
        echo "The new release failed to start; restoring the previous release." >&2
        if [ "$had_previous_unit" = true ]; then
            install -m 0644 "$previous_unit" "/etc/systemd/system/$unit_name"
        else
            systemctl disable "$unit_name" >/dev/null 2>&1 || true
            rm -f "/etc/systemd/system/$unit_name"
        fi
        systemctl daemon-reload
        if [ -n "$previous_release" ] && [ -d "$previous_release" ]; then
            rollback_link=$application_root/.current.rollback.$$.tmp
            ln -s "$previous_release" "$rollback_link"
            mv -Tf "$rollback_link" "$current_link"
            if ! systemctl restart "$unit_name" || ! service_ready; then
                echo "Rollback failed to restore the previous service; manual recovery is required." >&2
            fi
        else
            rm -f "$current_link"
            systemctl stop "$unit_name" || true
        fi
        exit 1
    fi
fi

echo "DEPLOYED_RELEASE=$release_id"
echo "PREVIOUS_RELEASE=${previous_release:-none}"
echo "CURRENT_RELEASE=$(readlink -f "$current_link")"
echo "SERVICE_STATE=$(systemctl is-active "$unit_name" 2>/dev/null || true)"
if [ "$activation" = defer ]; then
    echo "Activation was deferred; restart the service after the current exposure."
fi
'@
    $encodedScript = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes(($remoteScript -replace "`r", "")))
    & ssh.exe $Target "printf '%s' '$encodedScript' | base64 -d | bash -s -- '$remoteArchive' '$remoteStage' '$releaseId' '$bundleManifestHash' '$activation'"
    Assert-LastExitCode "Remote release installation"
    $remoteArchiveUploaded = $false

    Write-Output "Release $releaseId deployed successfully."
    if (-not $RestartService) {
        Write-Output "The running service was not restarted. Activate later with: ssh $Target sudo systemctl restart euv-acquisition"
    }
}
finally {
    if ($remoteArchiveUploaded) {
        & ssh.exe -o BatchMode=yes -o ConnectTimeout=5 $Target "rm -f -- '$remoteArchive'; rm -rf -- '$remoteStage'" 2>$null
    }
    # Never recursively remove an unchecked or unexpectedly resolved path.
    $resolvedTemporaryRoot = [IO.Path]::GetFullPath($temporaryRoot)
    $expectedTemporaryParent = [IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd('\', '/')
    if ((Split-Path $resolvedTemporaryRoot -Parent).TrimEnd('\', '/') -ne $expectedTemporaryParent -or
        (Split-Path $resolvedTemporaryRoot -Leaf) -notmatch '^euv-acquisition-deploy-[a-f0-9]{32}$') {
        throw "Refusing cleanup of unexpected temporary path: $resolvedTemporaryRoot"
    }
    Remove-Item -LiteralPath $resolvedTemporaryRoot -Recurse -Force -ErrorAction SilentlyContinue
}
