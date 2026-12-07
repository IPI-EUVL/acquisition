"""Owned finite capture jobs for the existing acquisition service connection."""
from __future__ import annotations

import json
import os
from pathlib import Path
import threading
from uuid import UUID

from euv_acquisition.waveforms import WaveformCaptureConfig, WaveformCaptureError, validate_averaging_metadata, validate_count
from euv_acquisition.waveform_store import WaveformManifest, file_digest, read_waveforms, write_waveforms


class FiniteCaptureManager:
    def __init__(self, root, factory, *, source_kind, source_id, log=None):
        self.root = Path(root) / "finite-waveforms"
        self.root.mkdir(parents=True, exist_ok=True)
        self._factory = factory
        self._log = log
        self.source_kind, self.source_id = source_kind, source_id
        self._lock = threading.RLock()
        self._thread = None
        self._cancel = threading.Event()
        self._current = None
        self._source = None
        self._retained = {}
        for path in self.root.glob("*.json"):
            value = json.loads(path.read_text(encoding="utf-8"))
            identity = str(UUID(value["capture_id"]))
            if value["state"] == "capturing":
                value.update(state="failed", error="Capture service restarted before completion was confirmed.")
            artifact = self.root / f"wave_{identity}.h5"
            if value.get("manifest") is None and artifact.is_file():
                batch = read_waveforms(artifact)
                if batch.metadata["capture_id"] != identity:
                    raise ValueError("Recovered waveform file belongs to another capture.")
                value["manifest"] = WaveformManifest(UUID(identity), artifact.name, artifact.stat().st_size,
                                                     file_digest(artifact), batch.count).to_dict()
            self._retained[identity] = value

    def _emit(self, message, **fields):
        if self._log is not None:
            try:
                self._log(message, **fields)
            except Exception:
                pass

    @property
    def active(self):
        with self._lock:
            # The terminal state is published only after device cleanup and
            # persistence, under this lock. The thread may take another moment
            # to return, but it no longer owns any device or artifact work.
            return (self._thread is not None and self._thread.is_alive()
                    and self._retained.get(self._current, {}).get("state") == "capturing")

    @property
    def retained(self):
        with self._lock:
            return bool(self._retained)

    def status(self, capture_id=None):
        with self._lock:
            if capture_id is not None:
                identity = str(UUID(str(capture_id)))
                if identity not in self._retained:
                    raise ValueError("Waveform capture was not found.")
                return dict(self._retained[identity])
            return {"active": self.active, "captures": [dict(v) for v in self._retained.values()]}

    def _save(self, value):
        path = self.root / f"{value['capture_id']}.json"
        temporary = path.with_suffix(".tmp")
        with temporary.open("w", encoding="utf-8") as output:
            json.dump(value, output, allow_nan=False)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)

    def start(self, capture_id, config, count):
        validate_count(count)
        identity = str(UUID(str(capture_id)))
        config = WaveformCaptureConfig.from_dict(config)
        with self._lock:
            previous = self._retained.get(identity)
            if previous is not None:
                if (WaveformCaptureConfig.from_dict(previous["configuration"]).to_dict() != config.to_dict()
                        or previous["count"] != count):
                    raise ValueError("Capture ID was already used with different settings.")
                return dict(previous)
            if self.active or self._retained:
                raise RuntimeError("A finite capture or retained waveform artifact requires completion and acknowledgement first.")
            self._current = identity
            self._cancel = threading.Event()
            value = {"capture_id": identity, "state": "capturing", "count": count, "manifest": None, "error": None,
                     "source_kind": self.source_kind, "source_id": self.source_id, "configuration": config.to_dict(),
                     "cleanup_confirmed": False}
            self._save(value)
            self._retained[identity] = value
            self._thread = threading.Thread(target=self._capture, args=(identity, config, count), name="finite-waveform-capture", daemon=True)
            self._thread.start()
            self._emit(f"Finite waveform capture {identity} started for {count} waveform records.",
                       event="waveform_capture_started", capture_id=identity, count=count,
                       source_kind=self.source_kind, source_id=self.source_id, configuration=config.to_dict())
            return dict(value)

    def _capture(self, identity, config, count):
        source, batch, error = None, None, None
        cleanup_confirmed = True
        try:
            source = self._factory(config)
            self._source = source
            if not self._cancel.is_set():
                source.open()
                if not self._cancel.is_set():
                    batch = source.capture(count, self._cancel)
        except WaveformCaptureError as exc:
            batch, error = exc.partial, str(exc)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
        finally:
            if source is not None:
                try:
                    source.close()
                except Exception as exc:
                    cleanup_confirmed = False
                    error = (error + "; " if error else "") + f"Capture cleanup failed: {exc}"
        manifest = None
        try:
            if batch is None and error is None and not self._cancel.is_set():
                error = "Capture source returned no waveform batch."
            if batch is not None:
                if set(batch.channels) != set(config.channels) or batch.count > count:
                    raise ValueError("Capture source returned unexpected channels or too many waveforms.")
                confirmed = validate_averaging_metadata(batch, config)
                if config.waveform_mode == "average":
                    if any(n != config.averaging_count for n in confirmed) and error is None and not self._cancel.is_set():
                        error = f"Incomplete waveform average: requested {config.averaging_count}, confirmed {confirmed}."
                manifest = write_waveforms(self.root / f"wave_{identity}.h5", batch, capture_id=UUID(identity),
                    source_kind=self.source_kind, source_id=self.source_id, config=config)
                if batch.count != count and not self._cancel.is_set() and error is None:
                    error = f"Captured {batch.count} of {count} requested waveforms."
        except Exception as exc:
            error = (error + "; " if error else "") + f"Waveform persistence failed: {exc}"
        with self._lock:
            value = self._retained[identity]
            value.update(state="failed" if error else "cancelled" if self._cancel.is_set() else "completed",
                         error=error, manifest=None if manifest is None else manifest.to_dict(),
                         cleanup_confirmed=cleanup_confirmed)
            try:
                self._save(value)
            except Exception as exc:
                value.update(state="failed", error=(error + "; " if error else "") + f"Capture journal persistence failed: {exc}")
            self._emit(f"Finite waveform capture {identity} {value['state']}: {value['error'] or 'waveforms retained'}.",
                       event="waveform_capture_finished", level="ERROR" if value["error"] else "INFO",
                       capture_id=identity, requested=count, captured=0 if batch is None else batch.count,
                       cleanup_confirmed=cleanup_confirmed, error=value["error"], manifest=value["manifest"])

    def stop(self, capture_id=None):
        with self._lock:
            if capture_id is not None and str(UUID(str(capture_id))) != self._current:
                return self.status(capture_id)
            self._cancel.set()
            return self.status(capture_id)

    def artifact(self, capture_id):
        status = self.status(capture_id)
        if status["manifest"] is None:
            raise ValueError("Capture has no persisted waveform artifact.")
        manifest = WaveformManifest.from_dict(status["manifest"])
        return manifest, self.root / manifest.filename

    def _recover_artifact(self, value):
        identity = value["capture_id"]
        path = self.root / f"wave_{identity}.h5"
        if value.get("manifest") is None and path.is_file():
            batch = read_waveforms(path)
            if batch.metadata["capture_id"] != identity:
                raise ValueError("Retained waveform file belongs to another capture.")
            value["manifest"] = WaveformManifest(UUID(identity), path.name, path.stat().st_size,
                                                 file_digest(path), batch.count).to_dict()

    def acknowledge(self, capture_id):
        identity = str(UUID(str(capture_id)))
        with self._lock:
            if self.active:
                raise RuntimeError("Wait for finite capture cleanup before acknowledging its artifact.")
            if identity not in self._retained:
                return {"capture_id": identity, "acknowledged": True}
            value = self.status(identity)
            if value["manifest"] is None and (self.root / f"wave_{identity}.h5").is_file():
                raise RuntimeError("An unindexed waveform artifact exists; recover and import it before acknowledgement.")
            if not value.get("cleanup_confirmed", False):
                raise RuntimeError("Capture device cleanup is unconfirmed; explicit waveform recovery is required.")
            if value["manifest"] is not None:
                manifest = WaveformManifest.from_dict(value["manifest"])
                (self.root / manifest.filename).unlink(missing_ok=True)
            (self.root / f"{identity}.json").unlink(missing_ok=True)
            self._retained.pop(identity)
            return {"capture_id": identity, "acknowledged": True}

    def recover(self, capture_id):
        """Explicitly retry device cleanup without discarding retained waveforms."""
        identity = str(UUID(str(capture_id)))
        with self._lock:
            if self.active:
                raise RuntimeError("Wait for the capture worker before recovering device cleanup.")
            value = self.status(identity)
            self._recover_artifact(value)
            if value["state"] == "capturing":
                value.update(state="failed", error="Interrupted waveform worker recovered by operator.")
            if not value.get("cleanup_confirmed", False):
                if self._source is not None:
                    self._source.close()
                # Failed scope shutdown may already have closed the transport.
                # Repeating close on that object is not evidence of device STOP.
                # Explicit recovery establishes a fresh connection, configures
                # the idle source, and confirms its normal close operation.
                source = self._factory(WaveformCaptureConfig.from_dict(value["configuration"]))
                self._source = source
                try:
                    source.open()
                finally:
                    source.close()
                value["cleanup_confirmed"] = True
            self._save(value)
            self._retained[identity] = value
            return dict(value)

    def close(self, timeout=10.0):
        self.stop()
        if self._thread is not None:
            self._thread.join(timeout)
        if self.active:
            raise TimeoutError("Finite waveform capture has not completed cleanup.")
