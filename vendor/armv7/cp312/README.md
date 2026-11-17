# CPython 3.12 ARMv7 runtime

This profile targets the replacement STEMlab 125-14: Red Pitaya OS 3.00 build
57, Ubuntu 24.04.4 ARMhf, CPython 3.12.3, and its existing NumPy 2.4.1 and
vendor `rp` binding. It bundles h5py 3.16.0 and HDF5 1.10.10 for loading only
inside the acquisition release.

The wheel is `h5py-3.16.0-cp312-cp312-linux_armv7l.whl`. `runtime.json` declares
the required versions; `SHA256SUMS` covers the wheel, metadata, and libraries in
`hdf5-runtime`. The build and board-validation results must be checked before
using a newly generated artifact set; this procedure does not itself record
successful deployment or physical acquisition acceptance.

## Build inputs and provenance

Run `scripts/build_red_pitaya_cp312.sh` only in a disposable Ubuntu ARMv7
container. Use the pinned image:

```text
ubuntu@sha256:73b999393d07f2bf65a40373778a44dc9a6d54ad7718d29247d8ff9413c4d6a8
```

Select `--platform linux/arm/v7` and provide the following under `/work/input`:

- `board-build-input.tar.gz`: copies of the board's NumPy 2.4.1 and Cython
  3.0.11 package directories, their distribution metadata, and `cython.py`.
- The official `h5py-3.16.0.tar.gz` source distribution.
- `h5py-source.json`: source URL and provenance for that distribution.
- `SHA256SUMS`: checksums for the build inputs.

The h5py source distribution SHA-256 is:

```text
a0dbaad796840ccaa67a4c144a0d0c8080073c34c76d5a6941d6818678ef2738
```

Mount the build script into the container and run it with Bash. The script
writes its resulting wheel, runtime libraries, and metadata under
`/work/output`. Keep input and output mounts separate, retain the build log,
and inspect the resulting provenance before placing artifacts in this profile.
The script uses the copied NumPy for the build ABI; it does not rebuild NumPy
or the vendor Red Pitaya extension. Do not run this build script on the board.

## Validate and deploy

From the repository root on Windows, use an explicit Python 3.10 or newer
interpreter for building the application and dependency wheels:

```powershell
$deployPython = 'C:\Users\alpdo\AppData\Local\Python\pythoncore-3.13-64\python.exe'
.\scripts\deploy_red_pitaya.ps1 -Python $deployPython -RuntimeProfile cp312 -ValidateArtifactsOnly
.\scripts\deploy_red_pitaya.ps1 -Python $deployPython -RuntimeProfile cp312
```

The first command checks local artifacts only. The second performs board
preflight and stages the immutable release without restarting a running
service. When the instrument is idle, add `-RestartService -ConfirmInstrumentIdle`
to activate it and check stable service/listener readiness. Deployment checks
must include the intended Python/NumPy/h5py/HDF5 versions, vendor `rp` import,
a compressed HDF5 round trip, and isolated worker scheduling before activation.
Physical capture validation remains a separate gate described in the main
README.
## Validation and deployment recorded 2026-11-16

The wheel SHA-256 is
`7e827bd9a6f943c6d87712cf8614d0449ab3fd360597de2cbb8a0dc558bd068a`.
The ARMv7 build and gzip-compressed HDF5 round trip passed. On the replacement
board, all 97 acquisition tests passed; the seven PowerShell-only artifact
tests were skipped there and passed separately on Windows.

A 60-second simulated acquisition used the production CPU 0 / CPU 1 FIFO-20
split, queue sizes, capture window, and SD-backed storage. It captured,
analyzed, and persisted 5,761 pulses at 96.00145 Hz with zero skipped simulated
trigger slots or terminal faults. All 24 HDF5 snapshots passed hash and content
verification. Capture, IPC, and persistence queue high-water marks were 2;
snapshot-write p95 was 611 ms, and stop/drain completed in 0.658 seconds.

Release `0.1.4-cp312-b0e5b9b38a87` was installed and activated on `rp-f0fc56`.
The service was enabled, running with zero restarts, and owned both acquisition
listeners. The existing controller at `10.11.13.221` connected automatically;
its connection was left intact. The production spool remained empty.
These checks did not initialize the physical ADC or validate external triggers.
