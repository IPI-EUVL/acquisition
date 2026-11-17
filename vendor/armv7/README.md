# ARMv7 runtimes

`scripts/deploy_red_pitaya.ps1` selects a checksummed, release-local runtime by
`-RuntimeProfile`. The default is `cp312`; the files directly in this directory
remain the original `cp310` runtime.

| Profile | Artifact directory | Board Python / NumPy | h5py / HDF5 |
| --- | --- | --- | --- |
| `cp312` | [`cp312`](cp312/README.md) | 3.12 / 2.4.1 | 3.16.0 / 1.10.10 |
| `cp310` | This directory | 3.10 / 2.2.5 | 3.11.0 / 1.10.7 |

Each profile has `runtime.json` for exact runtime versions and `SHA256SUMS`
covering that metadata, its h5py wheel, and required HDF5 libraries. Validate
one locally before deploying:

```powershell
.\scripts\deploy_red_pitaya.ps1 -RuntimeProfile cp312 -ValidateArtifactsOnly
```

A missing or mismatched artifact fails validation. h5py and its shared libraries
are loaded from the release directory. Deployment uses the board's existing
NumPy and `/opt/redpitaya/lib/python` bindings without replacing system or
`/usr/local` Python packages. Build provenance and board acceptance must be
recorded separately; a checksum match alone does not establish compatibility.

## Original CPython 3.10 profile

- Target: Ubuntu 22.04 ARMhf, ARMv7 EABI5, CPython 3.10.12.
- h5py: 3.11.0 built from the official PyPI source distribution.
- NumPy build ABI: 2.2.5, matching the original Red Pitaya installation.
- HDF5: Jammy 1.10.7 runtime libraries loaded through the release-local `LD_LIBRARY_PATH`.
- Build environment: Ubuntu 22.04 ARMhf under QEMU, Cython 3.3.0, setuptools 84.0.0.

Validation on the original board passed with the vendor
`/opt/redpitaya/lib/python/_rp_py.so` and a gzip-compressed HDF5 dataset round
trip. Select this profile with `-RuntimeProfile cp310`; it is not compatible
with the replacement board's CPython 3.12 interpreter.
