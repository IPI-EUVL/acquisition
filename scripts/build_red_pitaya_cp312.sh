#!/usr/bin/env bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
export OPENBLAS_NUM_THREADS=1
export OMP_NUM_THREADS=1
exec > >(tee /work/output/build.log) 2>&1

test -f /.dockerenv
test "$(uname -m)" = armv7l
(cd /work/input && sha256sum --check SHA256SUMS)
apt-get update
apt-get install -y --no-install-recommends \
  ca-certificates build-essential python3-dev python3-venv pkg-config \
  libopenblas0-pthread libhdf5-dev=1.10.10+repack-3.1ubuntu4

mkdir -p /build /work/output/hdf5-runtime
python3 -m venv /build/venv
site=/build/venv/lib/python3.12/site-packages
tar -xzf /work/input/board-build-input.tar.gz -C "$site"
/build/venv/bin/python -m pip install --disable-pip-version-check \
  setuptools==82.0.1 wheel==0.42.0 packaging==26.2 pkgconfig==1.5.5
/build/venv/bin/python - <<'PY'
import sys, numpy, Cython
assert sys.version_info[:2] == (3, 12), sys.version
assert numpy.__version__ == '2.4.1', numpy.__version__
assert Cython.__version__ == '3.0.11', Cython.__version__
print('BUILD_ENVIRONMENT_OK', sys.version, numpy.__version__, Cython.__version__, flush=True)
PY

tar -xzf /work/input/h5py-3.16.0.tar.gz -C /build
export CFLAGS='-O2 -g0'
export HDF5_DIR=/usr/lib/arm-linux-gnueabihf/hdf5/serial
export H5PY_SETUP_REQUIRES=0
/build/venv/bin/python -m pip wheel --no-build-isolation --no-deps --no-cache-dir \
  --wheel-dir /work/output /build/h5py-3.16.0

for library in libaec.so.0 libsz.so.2 libhdf5_serial.so.103 libhdf5_serial_hl.so.100; do
  cp -L "/usr/lib/arm-linux-gnueabihf/$library" "/work/output/hdf5-runtime/$library"
done
/build/venv/bin/python -m pip install --no-index --no-deps /work/output/h5py-3.16.0-cp312-cp312-linux_armv7l.whl
LD_LIBRARY_PATH=/work/output/hdf5-runtime /build/venv/bin/python - <<'PY'
import json, os, pathlib, platform, subprocess, sys, tempfile
import Cython, h5py, numpy as np
assert h5py.__version__ == '3.16.0'
assert h5py.version.hdf5_version == '1.10.10', h5py.version.info
with tempfile.TemporaryDirectory() as directory:
    path = pathlib.Path(directory) / 'roundtrip.h5'
    expected = np.arange(3750, dtype=np.float32).reshape(3, 1250)
    with h5py.File(path, 'w') as out:
        out.create_dataset('samples', data=expected, compression='gzip', shuffle=True)
        out.attrs['source_id'] = 'red-pitaya'
    with h5py.File(path, 'r') as source:
        np.testing.assert_array_equal(source['samples'][:], expected)
        assert source.attrs['source_id'] == 'red-pitaya'
print('ARMV7_HDF5_ROUNDTRIP_OK', flush=True)
packages = subprocess.check_output(['dpkg-query', '-W', '-f=${Package} ${Version} ${Architecture}\n'], text=True)
pathlib.Path('/work/output/build-packages.txt').write_text(packages)
record = {
    'schema_version': 1,
    'target': 'Red Pitaya OS 3.00 build 57 / Ubuntu 24.04 ARMhf',
    'builder_image': 'ubuntu@sha256:73b999393d07f2bf65a40373778a44dc9a6d54ad7718d29247d8ff9413c4d6a8',
    'architecture': platform.machine(),
    'python': sys.version,
    'numpy': np.__version__,
    'numpy_origin': 'Copied unchanged from replacement board rp-f0fc56; linked to Ubuntu OpenBLAS',
    'cython': Cython.__version__,
    'h5py': h5py.__version__,
    'hdf5': h5py.version.hdf5_version,
    'compiler': subprocess.check_output(['gcc', '--version'], text=True).splitlines()[0],
    'cflags': os.environ.get('CFLAGS'),
    'source': json.loads(pathlib.Path('/work/input/h5py-source.json').read_text()),
}
pathlib.Path('/work/output/provenance.json').write_text(json.dumps(record, indent=2) + '\n')
PY
ldd /build/venv/lib/python3.12/site-packages/h5py/h5*.so > /work/output/native-linkage.txt
sha256sum /work/input/board-build-input.tar.gz > /work/output/build-input.sha256
printf 'BUILD_COMPLETE\n'
