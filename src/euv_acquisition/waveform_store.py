"""Durable, uncompressed finite waveform artifacts; independent of dose snapshots."""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
from uuid import UUID, uuid4

import h5py
import numpy as np

from euv_acquisition.waveforms import WaveformBatch


@dataclass(frozen=True)
class WaveformManifest:
    capture_id: UUID
    filename: str
    byte_count: int
    sha256: str
    count: int

    def to_dict(self):
        return asdict(self) | {"capture_id": str(self.capture_id)}

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict) or set(value) != set(cls.__dataclass_fields__):
            raise ValueError("Invalid waveform manifest fields.")
        result = cls(**(value | {"capture_id": UUID(str(value["capture_id"]))}))
        if result.filename != f"wave_{result.capture_id}.h5":
            raise ValueError("Waveform artifact filename does not match capture ID.")
        if isinstance(result.count, bool) or not isinstance(result.count, int) or result.count < 0:
            raise ValueError("Waveform count must be non-negative.")
        if isinstance(result.byte_count, bool) or not isinstance(result.byte_count, int) or result.byte_count < 1:
            raise ValueError("Waveform artifact must have a positive byte count.")
        if not isinstance(result.sha256, str) or len(result.sha256) != 64 or any(c not in "0123456789abcdef" for c in result.sha256):
            raise ValueError("Invalid waveform artifact digest.")
        return result


def file_digest(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_waveforms(path, batch, *, capture_id, source_kind, source_id, config):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        with h5py.File(temporary, "w") as output:
            output.attrs["schema_version"] = 1
            output.attrs["capture_id"] = str(capture_id)
            output.attrs["source_kind"] = source_kind
            output.attrs["source_id"] = source_id
            output.attrs["configuration_json"] = json.dumps(config.to_dict(), allow_nan=False)
            output.attrs["metadata_json"] = json.dumps(batch.metadata, allow_nan=False)
            output.create_dataset("time_seconds", data=batch.time_seconds)
            output.create_dataset("captured_at_unix_ns", data=batch.captured_at_unix_ns)
            channels = output.create_group("channels")
            for channel, values in batch.channels.items():
                channels.create_dataset(str(channel), data=values)
            output.flush()
        with temporary.open("r+b") as source:
            os.fsync(source.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return WaveformManifest(capture_id, path.name, path.stat().st_size, file_digest(path), batch.count)


def read_waveforms(path, *, manifest=None):
    path = Path(path)
    if manifest is not None and (path.stat().st_size != manifest.byte_count or file_digest(path) != manifest.sha256):
        raise ValueError("Waveform artifact size or checksum does not match its manifest.")
    with h5py.File(path, "r") as source:
        if source.attrs.get("schema_version") != 1 or set(source) != {"channels", "time_seconds", "captured_at_unix_ns"}:
            raise ValueError("Unsupported waveform artifact schema.")
        capture_id = UUID(source.attrs["capture_id"])
        metadata = json.loads(source.attrs["metadata_json"])
        metadata.update(source_kind=str(source.attrs["source_kind"]), source_id=str(source.attrs["source_id"]),
                        capture_id=str(capture_id), configuration=json.loads(source.attrs["configuration_json"]))
        batch = WaveformBatch({int(c): source["channels"][c][:] for c in source["channels"]},
                              source["time_seconds"][:], source["captured_at_unix_ns"][:], metadata)
    if manifest is not None and (manifest.capture_id != capture_id or manifest.count != batch.count):
        raise ValueError("Waveform artifact identity or count does not match its manifest.")
    return batch
