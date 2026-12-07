from __future__ import annotations

import hashlib
import os
from pathlib import Path
from uuid import uuid4

from euv_acquisition.protocol import ARTIFACT_CHUNK_BYTES, PROTOCOL_VERSION, receive_exact, receive_frame
from euv_acquisition.waveform_store import WaveformManifest


def receive_waveform_artifact(connection, destination, *, progress=None):
    header = receive_frame(connection)
    if set(header) != {"protocol_version", "type", "manifest"} or header["protocol_version"] != PROTOCOL_VERSION or header["type"] != "artifact":
        raise ValueError(f"Invalid waveform artifact response: {header}")
    manifest = WaveformManifest.from_dict(header["manifest"])
    directory = Path(destination)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / manifest.filename
    temporary = directory / f".{manifest.filename}.{uuid4().hex}.tmp"
    digest = hashlib.sha256()
    remaining = manifest.byte_count
    try:
        with temporary.open("xb") as output:
            while remaining:
                chunk = receive_exact(connection, min(ARTIFACT_CHUNK_BYTES, remaining))
                digest.update(chunk)
                output.write(chunk)
                remaining -= len(chunk)
                if progress is not None:
                    progress(manifest.byte_count - remaining, manifest.byte_count)
            output.flush()
            os.fsync(output.fileno())
        if digest.hexdigest() != manifest.sha256:
            raise ValueError("Waveform artifact transfer checksum differs from its manifest.")
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return manifest
