from __future__ import annotations

import math
import queue
import socket
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID, uuid4

from euv_acquisition.models import PulseReport
from euv_acquisition.pipeline import CapturePipeline, PipelineConfig
from euv_acquisition.protocol import (
    PROTOCOL_VERSION,
    command_message,
    heartbeat_message,
    is_heartbeat,
    receive_artifact,
    receive_frame,
    response_message,
    send_artifact,
    send_frame,
    validate_command_message,
    validate_response_message,
)
from euv_acquisition.session import CaptureEngine, CapturePurpose, CaptureSessionState, CaptureUpdate
from euv_acquisition.snapshot import SnapshotManifest


class ServiceLogger(Protocol):
    def log(self, message: str, **kwargs: Any) -> None: ...


class SimulatorControlProvider(Protocol):
    def set_control(self, name: str, enabled: bool) -> None: ...

    def restore_nominal(self) -> None: ...

    def status_value(self) -> dict[str, Any]: ...


@dataclass(frozen=True)
class ServiceConfig:
    host: str = "127.0.0.1"
    control_port: int = 11760
    artifact_port: int = 11761
    controller_watchdog_seconds: float = 5.0
    capture_poll_seconds: float = 0.001
    capture_queue_capacity: int = 32
    persistence_queue_capacity: int = 8
    control_queue_capacity: int = 512
    pipeline_drain_timeout_seconds: float = 10.0
    pipeline_startup_timeout_seconds: float = 20.0

    def __post_init__(self) -> None:
        for name in ("control_port", "artifact_port"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= 65535:
                raise ValueError(f"{name} must be a TCP port number.")
        for name in (
            "capture_queue_capacity",
            "persistence_queue_capacity",
            "control_queue_capacity",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer.")
        for name in (
            "controller_watchdog_seconds",
            "capture_poll_seconds",
            "pipeline_drain_timeout_seconds",
            "pipeline_startup_timeout_seconds",
        ):
            value = getattr(self, name)
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError(f"{name} must be finite and positive.")


@dataclass(frozen=True)
class _QueuedControlFrame:
    connection: socket.socket
    generation: int
    value: dict[str, Any]
    enqueued_at_monotonic_ns: int


@dataclass(frozen=True)
class _QueuedControlCommand:
    request_id: UUID
    command: str
    payload: dict[str, Any]


class AcquisitionServer:
    def __init__(
        self,
        engine: CaptureEngine,
        config: ServiceConfig = ServiceConfig(),
        *,
        logger: ServiceLogger | None = None,
        simulator_controls: SimulatorControlProvider | None = None,
        waveform_source_factory=None,
        waveform_instruments=None,
    ) -> None:
        self.engine = engine
        self.config = config
        self._logger = logger
        self._simulator_controls = simulator_controls
        self._waveform_instruments = waveform_instruments
        self._waveforms = None
        if waveform_source_factory is not None:
            from euv_acquisition.finite_capture import FiniteCaptureManager
            self._waveforms = FiniteCaptureManager(
                engine.snapshot_store.root, waveform_source_factory,
                source_kind=engine.source_kind, source_id=engine.source_id,
                log=self._log,
            )
        self._stop = threading.Event()
        self._control_listener: socket.socket | None = None
        self._artifact_listener: socket.socket | None = None
        self._control_connection: socket.socket | None = None
        self._control_lock = threading.Lock()
        self._control_generation = 0
        self._control_cancelled: threading.Event | None = None
        self._control_worker_done: threading.Event | None = None
        self._control_abort_reason: str | None = None
        self._control_outbox: queue.Queue[_QueuedControlFrame] = queue.Queue(
            maxsize=config.control_queue_capacity
        )
        self.pipeline = CapturePipeline(
            engine,
            PipelineConfig(
                capture_queue_capacity=config.capture_queue_capacity,
                persistence_queue_capacity=config.persistence_queue_capacity,
                capture_poll_seconds=config.capture_poll_seconds,
                drain_timeout_seconds=config.pipeline_drain_timeout_seconds,
                startup_timeout_seconds=config.pipeline_startup_timeout_seconds,
            ),
            emit_update=self._handle_pipeline_update,
        )
        self.engine.metrics.observe_queue(
            "control",
            depth=0,
            capacity=config.control_queue_capacity,
        )
        self._last_controller_activity = 0.0
        self._last_metrics_log = 0.0
        self._threads: list[threading.Thread] = []

    @property
    def control_address(self) -> tuple[str, int]:
        if self._control_listener is None:
            raise RuntimeError("Acquisition server is not started.")
        host, port = self._control_listener.getsockname()[:2]
        return host, port

    @property
    def artifact_address(self) -> tuple[str, int]:
        if self._artifact_listener is None:
            raise RuntimeError("Acquisition server is not started.")
        host, port = self._artifact_listener.getsockname()[:2]
        return host, port

    def start(self) -> None:
        if self._threads:
            raise RuntimeError("Acquisition server is already started.")
        orphaned = self.engine.spool.mark_active_session_orphaned()
        if orphaned is not None and orphaned.state is CaptureSessionState.ORPHANED:
            self._log(
                f"Marked interrupted capture session {orphaned.session_id} orphaned during server startup.",
                level="WARNING",
                event="capture_session_orphaned",
                session_id=str(orphaned.session_id),
            )
        self._control_listener = self._listener(self.config.control_port)
        self._artifact_listener = self._listener(self.config.artifact_port)
        self._log(
            f"Acquisition server listening on {self.control_address} for control and {self.artifact_address} for artifacts.",
            event="acquisition_server_started",
            control_address=self.control_address,
            artifact_address=self.artifact_address,
            source_kind=self.engine.source_kind,
            source_id=self.engine.source_id,
        )
        self._threads = [
            threading.Thread(target=self._write_control, name="euv-control-writer", daemon=True),
            threading.Thread(target=self._accept_control, name="euv-control-accept", daemon=True),
            threading.Thread(target=self._accept_artifact, name="euv-artifact-accept", daemon=True),
            threading.Thread(target=self._capture_loop, name="euv-pipeline-monitor", daemon=True),
        ]
        for thread in self._threads:
            thread.start()

    def close(self) -> None:
        self._log("Acquisition server shutdown requested.", event="acquisition_server_stopping")
        self._stop.set()
        if self._waveforms is not None:
            try:
                self._waveforms.close(self.config.pipeline_drain_timeout_seconds)
            except Exception as exc:
                self._log(f"Finite waveform cleanup failed: {exc}", level="ERROR", event="waveform_cleanup_failed")
        was_active = self.pipeline.active
        try:
            self.pipeline.shutdown("Acquisition server is shutting down.")
        except Exception as exc:
            self._log(
                f"Capture pipeline shutdown failed: {type(exc).__name__}: {exc}",
                level="ERROR",
                event="pipeline_shutdown_failed",
            )
        if was_active:
            self._log("Aborted active capture because the acquisition server is shutting down.", level="WARNING", event="capture_aborted")
        for listener in (self._control_listener, self._artifact_listener):
            if listener is not None:
                listener.close()
        with self._control_lock:
            connection = self._control_connection
            self._control_connection = None
        if connection is not None:
            connection.close()
        for thread in self._threads:
            thread.join(timeout=2.0)
        self._threads.clear()
        self._log("Acquisition server stopped.", event="acquisition_server_stopped")

    def _listener(self, port: int) -> socket.socket:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.config.host, port))
        listener.listen()
        listener.settimeout(0.1)
        return listener

    def _accept_control(self) -> None:
        assert self._control_listener is not None
        while not self._stop.is_set():
            try:
                connection, _address = self._control_listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            with self._control_lock:
                active = self._control_connection
                if active is None:
                    self._control_generation += 1
                    self._control_connection = connection
                    generation = self._control_generation
                    cancelled = threading.Event()
                    worker_done = threading.Event()
                    self._control_cancelled = cancelled
                    self._control_worker_done = worker_done
                    self._control_abort_reason = None
                    self._last_controller_activity = time.monotonic()
                    accepted = True
                else:
                    accepted = False
            if not accepted:
                self._log("Rejected an additional control connection because another controller is already connected.", level="WARNING", event="control_connection_rejected")
                try:
                    send_frame(connection, {"protocol_version": PROTOCOL_VERSION, "type": "error", "error": "A controller is already connected."})
                finally:
                    connection.close()
                continue
            self._log(f"Accepted control connection from {_address}.", event="control_connection_accepted", peer=str(_address))
            thread = threading.Thread(
                target=self._serve_control,
                args=(connection, generation, cancelled, worker_done),
                name="euv-control-client",
                daemon=True,
            )
            thread.start()

    def _serve_control(
        self,
        connection: socket.socket,
        generation: int,
        cancelled: threading.Event,
        worker_done: threading.Event,
    ) -> None:
        # A long source.open() must not prevent receipt of controller heartbeats.
        # Commands remain serialized and bounded within this connection's owner.
        commands: queue.Queue[_QueuedControlCommand] = queue.Queue(maxsize=16)
        worker = threading.Thread(
            target=self._run_control_commands,
            args=(connection, generation, cancelled, worker_done, commands),
            name="euv-control-commands",
            daemon=True,
        )
        worker.start()
        try:
            while not self._stop.is_set() and not cancelled.is_set():
                message = receive_frame(connection)
                with self._control_lock:
                    if self._control_connection is not connection or self._control_generation != generation:
                        break
                    self._last_controller_activity = time.monotonic()
                if is_heartbeat(message):
                    self._send_control(heartbeat_message(), connection=connection, generation=generation)
                    continue
                request_id, command, payload = validate_command_message(message)
                try:
                    commands.put_nowait(_QueuedControlCommand(request_id, command, payload))
                except queue.Full:
                    self._fail_control_transport(
                        connection, generation, RuntimeError("Control command queue reached its capacity of 16 commands.")
                    )
                    break
        except (ConnectionError, OSError, ValueError) as exc:
            self._log(
                f"Control connection ended: {type(exc).__name__}: {exc}",
                level="WARNING",
                event="control_connection_ended",
            )
        finally:
            self._cancel_control(connection, generation, "Controlling client disconnected.")
            self._log("Control connection closed.", event="control_connection_closed")

    def _run_control_commands(self, connection, generation, cancelled, worker_done, commands) -> None:
        try:
            while not self._stop.is_set() and not cancelled.is_set():
                try:
                    queued = commands.get(timeout=0.05)
                except queue.Empty:
                    continue
                with self._control_lock:
                    current = self._control_connection is connection and self._control_generation == generation
                if not current or cancelled.is_set():
                    break
                request_id, command, payload = queued.request_id, queued.command, queued.payload
                command_log_level = "DEBUG" if command in ("status", "waveform_status") else "INFO"
                self._log(
                    f"Received control command {command} ({request_id}).",
                    level=command_log_level,
                    event="control_command_received",
                    command=command,
                    request_id=str(request_id),
                    payload=payload,
                )
                try:
                    result = self._handle_command(command, payload)
                except Exception as exc:
                    error = f"{type(exc).__name__}: {exc}"
                    self._log(
                        f"Control command {command} ({request_id}) failed: {error}",
                        level="ERROR",
                        event="control_command_failed",
                        command=command,
                        request_id=str(request_id),
                        error=error,
                    )
                    self._send_control(
                        response_message(request_id, ok=False, error=error),
                        connection=connection,
                        generation=generation,
                    )
                else:
                    self._log(
                        f"Control command {command} ({request_id}) completed.",
                        level=command_log_level,
                        event="control_command_completed",
                        command=command,
                        request_id=str(request_id),
                        result=self._command_result_for_log(result),
                    )
                    self._send_control(
                        response_message(request_id, ok=True, result=result),
                        connection=connection,
                        generation=generation,
                    )
        except Exception as exc:
            self._cancel_control(
                connection,
                generation,
                f"Control command worker failed: {type(exc).__name__}: {exc}",
            )
        finally:
            # Retain ownership until the old command and its capture cleanup have
            # finished. No queued old command or response can reach a new owner.
            if cancelled.is_set():
                try:
                    self.pipeline.abort(self._control_abort_reason or "Controlling client disconnected.")
                except Exception as exc:
                    self._log(
                        f"Disconnected controller cleanup is still pending: {type(exc).__name__}: {exc}",
                        level="ERROR",
                        event="control_cleanup_pending",
                    )
            worker_done.set()
            self._release_cancelled_control()

    def _cancel_control(self, connection: socket.socket, generation: int, reason: str) -> bool:
        with self._control_lock:
            if self._control_connection is not connection or self._control_generation != generation:
                return False
            self._control_generation += 1
            self._control_abort_reason = reason
            assert self._control_cancelled is not None
            self._control_cancelled.set()
            # This only sets pipeline state/events; it does not emit callbacks.
            # Keep the owner locked until the abort request is applied so it
            # cannot arrive after ownership has moved to another controller.
            self.pipeline.request_abort(reason)
            if self._waveforms is not None:
                self._waveforms.stop()
        try:
            connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        connection.close()
        return True

    def _release_cancelled_control(self) -> None:
        with self._control_lock:
            if (
                self._control_cancelled is not None
                and self._control_cancelled.is_set()
                and self._control_worker_done is not None
                and self._control_worker_done.is_set()
                and self.pipeline.cleanup_complete
                and (self._waveforms is None or not self._waveforms.active)
            ):
                self._control_connection = None
                self._control_cancelled = None
                self._control_worker_done = None
                self._control_abort_reason = None

    def _write_control(self) -> None:
        while not self._stop.is_set() or not self._control_outbox.empty():
            try:
                queued = self._control_outbox.get(timeout=0.05)
            except queue.Empty:
                continue
            try:
                with self._control_lock:
                    current = (
                        self._control_connection is queued.connection
                        and self._control_generation == queued.generation
                    )
                if current:
                    send_started_ns = time.monotonic_ns()
                    self.engine.metrics.record_duration(
                        "outbound_queue_wait",
                        send_started_ns - queued.enqueued_at_monotonic_ns,
                    )
                    send_frame(queued.connection, queued.value)
                    sent_at_ns = time.monotonic_ns()
                    self.engine.metrics.record_duration("socket_send", sent_at_ns - send_started_ns)
                    self.engine.metrics.increment("control_frames_sent")
                    if queued.value.get("type") == "pulse_report":
                        self.engine.metrics.increment("reports_sent")
                        report = queued.value.get("report")
                        captured_at_ns = report.get("captured_at_monotonic_ns") if isinstance(report, dict) else None
                        if (
                            isinstance(captured_at_ns, int)
                            and not isinstance(captured_at_ns, bool)
                            and captured_at_ns <= sent_at_ns
                        ):
                            self.engine.metrics.record_duration("trigger_to_report", sent_at_ns - captured_at_ns)
            except (OSError, ValueError) as exc:
                self._fail_control_transport(queued.connection, queued.generation, exc)
            finally:
                self._control_outbox.task_done()
                self.engine.metrics.observe_queue(
                    "control",
                    depth=self._control_outbox.qsize(),
                    capacity=self.config.control_queue_capacity,
                )

    def _accept_artifact(self) -> None:
        assert self._artifact_listener is not None
        while not self._stop.is_set():
            try:
                connection, _address = self._artifact_listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            thread = threading.Thread(target=self._serve_artifact, args=(connection,), name="euv-artifact-client", daemon=True)
            thread.start()

    def _serve_artifact(self, connection: socket.socket) -> None:
        try:
            request = receive_frame(connection)
            if isinstance(request, dict) and request.get("type") == "waveform_artifact_request":
                if set(request) != {"protocol_version", "type", "capture_id"} or request["protocol_version"] != PROTOCOL_VERSION:
                    raise ValueError("Invalid waveform artifact request.")
                if self._waveforms is None:
                    raise ValueError("Finite waveforms are not supported by this service.")
                manifest, path = self._waveforms.artifact(request["capture_id"])
                send_artifact(connection, manifest, path)
                return
            expected = {"protocol_version", "type", "snapshot_id"}
            if not isinstance(request, dict) or set(request) != expected:
                raise ValueError("Artifact request contains unknown or missing fields.")
            if request["protocol_version"] != PROTOCOL_VERSION or request["type"] != "artifact_request":
                raise ValueError("Unsupported artifact request type or protocol version.")
            snapshot_id = UUID(str(request["snapshot_id"]))
            manifest = self._find_snapshot(snapshot_id)
            self._log(
                f"Serving artifact {manifest.filename}.",
                event="artifact_transfer_started",
                snapshot_id=str(snapshot_id),
                filename=manifest.filename,
                byte_count=manifest.byte_count,
            )
            send_artifact(connection, manifest, self.engine.snapshot_store.path_for(manifest))
            self._log(
                f"Served artifact {manifest.filename}.",
                event="artifact_transfer_completed",
                snapshot_id=str(snapshot_id),
            )
        except (ConnectionError, OSError, ValueError) as exc:
            self._log(
                f"Artifact transfer failed: {type(exc).__name__}: {exc}",
                level="ERROR",
                event="artifact_transfer_failed",
            )
            try:
                send_frame(connection, {"protocol_version": PROTOCOL_VERSION, "type": "error", "error": f"{type(exc).__name__}: {exc}"})
            except OSError:
                pass
        finally:
            connection.close()

    def _capture_loop(self) -> None:
        while not self._stop.is_set():
            if self._waveforms is not None and self._waveforms.active:
                with self._control_lock:
                    if (self._control_cancelled is not None and self._control_cancelled.is_set()
                            or time.monotonic() - self._last_controller_activity >= self.config.controller_watchdog_seconds):
                        self._waveforms.stop()
            watchdog_inactive_for = None
            if self.pipeline.active and not self.pipeline.stopping:
                owner = None
                owner_generation = None
                try:
                    with self._control_lock:
                        owner = self._control_connection
                        owner_generation = self._control_generation
                        inactive_for = time.monotonic() - self._last_controller_activity
                        cancelled = self._control_cancelled is not None and self._control_cancelled.is_set()
                        abort_reason = self._control_abort_reason
                        if cancelled:
                            # Also catches disconnect just before begin_session.
                            self.pipeline.request_abort(abort_reason or "Controlling client disconnected.")
                        elif inactive_for >= self.config.controller_watchdog_seconds:
                            if self.pipeline.request_abort("Controlling client heartbeat timed out."):
                                watchdog_inactive_for = inactive_for
                except Exception as exc:
                    self._log(
                        f"Pipeline monitor failed: {type(exc).__name__}: {exc}",
                        level="ERROR",
                        event="pipeline_monitor_failed",
                    )
                    with self._control_lock:
                        if self._control_connection is owner and self._control_generation == owner_generation:
                            self.pipeline.request_abort(f"Pipeline monitor failure: {type(exc).__name__}: {exc}")
            if watchdog_inactive_for is not None:
                self._log(
                    f"Aborting capture because the controlling client heartbeat was stale for {watchdog_inactive_for:.3f}s.",
                    level="ERROR",
                    event="capture_watchdog_timeout",
                    inactive_seconds=watchdog_inactive_for,
                )
            now = time.monotonic()
            if self.pipeline.active and now - self._last_metrics_log >= 5.0:
                self._log_pipeline_metrics(event="pipeline_metrics_summary")
                self._last_metrics_log = now
            self._release_cancelled_control()
            self._stop.wait(self.config.capture_poll_seconds)

    def _handle_command(self, command: str, payload: dict[str, Any]) -> dict[str, Any]:
        if command.startswith("waveform_"):
            if self._waveforms is None:
                raise ValueError("This acquisition service does not support finite waveforms; update its backend service.")
            if command in ("waveform_instruments", "waveform_select_instrument"):
                if self._waveform_instruments is None:
                    raise ValueError("This service does not support VISA instrument discovery or selection.")
                if not self.pipeline.cleanup_complete or self._waveforms.active:
                    raise RuntimeError("Stop acquisition and finish device cleanup before accessing VISA discovery or selection.")
                if any(not item.get("cleanup_confirmed", False) for item in self._waveforms.status()["captures"]):
                    raise RuntimeError("Confirm waveform device cleanup before accessing VISA discovery or selection.")
                if command == "waveform_instruments":
                    if payload:
                        raise ValueError("waveform_instruments does not accept payload fields.")
                    return self._waveform_instruments.instruments()
                if set(payload) != {"resource"}:
                    raise ValueError("waveform_select_instrument requires only resource.")
                if self.engine.spool.load() is not None or self._waveforms.retained:
                    raise RuntimeError("Retained acquisition artifacts must be recovered before selecting another VISA instrument.")
                return self._waveform_instruments.select(payload["resource"])
            if command == "waveform_start":
                if set(payload) != {"capture_id", "config", "count"}:
                    raise ValueError("waveform_start requires capture_id, config, and count.")
                if not self.pipeline.cleanup_complete or self.engine.spool.load() is not None:
                    raise RuntimeError("Continuous capture or retained pulse artifacts must finish before finite capture.")
                if self._waveform_instruments is not None:
                    self._waveform_instruments.require_selected()
                return self._waveforms.start(payload["capture_id"], payload["config"], payload["count"])
            if command in ("waveform_status", "waveform_stop", "waveform_acknowledge", "waveform_recover"):
                if set(payload) != {"capture_id"}:
                    raise ValueError(f"{command} requires capture_id.")
                operation = {"waveform_status": self._waveforms.status, "waveform_stop": self._waveforms.stop,
                             "waveform_acknowledge": self._waveforms.acknowledge,
                             "waveform_recover": self._waveforms.recover}[command]
                return operation(payload["capture_id"])
            raise ValueError(f"Unknown finite waveform command {command}.")
        if command == "start_capture":
            if self._waveforms is not None and (self._waveforms.active or self._waveforms.retained):
                raise RuntimeError("Finite capture or retained waveform artifacts must finish before continuous capture.")
            if "session_id" not in payload or set(payload) - {"session_id", "purpose"}:
                raise ValueError("start_capture requires session_id and accepts optional purpose.")
            purpose = CapturePurpose(str(payload.get("purpose", CapturePurpose.EXPERIMENT.value)))
            session_id = self.pipeline.start_capture(UUID(str(payload["session_id"])), purpose)
            self._last_metrics_log = time.monotonic()
            self._log(
                f"Started {purpose.value} capture session {session_id}.",
                event="capture_started",
                session_id=str(session_id),
                purpose=purpose.value,
            )
            return {
                "session_id": str(session_id),
                "state": CaptureSessionState.ACTIVE.value,
            } | self._status_value()
        if command == "stop_capture":
            allowed = {"reason"}
            if set(payload) - allowed:
                raise ValueError("stop_capture accepts only an optional reason.")
            reason = str(payload.get("reason", "Capture stop requested."))
            self.pipeline.stop_capture(reason)
            self._log(
                f"Stopped capture session {self.engine.session_id}: {reason}",
                event="capture_stopped",
                reason=reason,
            )
            return self._status_value()
        if command == "flush_snapshot":
            if payload:
                raise ValueError("flush_snapshot does not accept payload fields.")
            self.pipeline.flush()
            self._log("Flushed the active capture snapshot.", event="capture_snapshot_flushed")
            return self._status_value()
        if command == "status":
            if set(payload) - {"include_snapshots"}:
                raise ValueError("status accepts only include_snapshots.")
            include_snapshots = payload.get("include_snapshots", True)
            if not isinstance(include_snapshots, bool):
                raise ValueError("include_snapshots must be boolean.")
            return self._status_value(include_snapshots=include_snapshots)
        if command == "list_snapshots":
            if payload:
                raise ValueError("list_snapshots does not accept payload fields.")
            manifest = self.engine.spool.load()
            return {"snapshots": [] if manifest is None else [item.to_dict() for item in manifest.snapshots]}
        if command == "acknowledge_snapshot":
            if set(payload) != {"snapshot_id"}:
                raise ValueError("acknowledge_snapshot requires only snapshot_id.")
            manifest = self.engine.spool.acknowledge(UUID(str(payload["snapshot_id"])))
            self._log(
                f"Acknowledged snapshot {payload['snapshot_id']} for session {manifest.session_id}.",
                event="snapshot_acknowledged",
                snapshot_id=str(payload["snapshot_id"]),
                session_id=str(manifest.session_id),
            )
            return {"session_id": str(manifest.session_id), "state": manifest.state.value}
        if command == "purge_snapshot":
            if set(payload) != {"snapshot_id"}:
                raise ValueError("purge_snapshot requires only snapshot_id.")
            snapshot_id = UUID(str(payload["snapshot_id"]))
            manifest = self.engine.spool.purge_snapshot(self.engine.snapshot_store, snapshot_id)
            self._log(
                f"Purged acknowledged snapshot {snapshot_id} for session {manifest.session_id}.",
                event="snapshot_purged",
                snapshot_id=str(snapshot_id),
                session_id=str(manifest.session_id),
            )
            return {"session_id": str(manifest.session_id), "purged": True}
        if command == "discard_diagnostic_session":
            if set(payload) != {"session_id"}:
                raise ValueError("discard_diagnostic_session requires only session_id.")
            session_id = UUID(str(payload["session_id"]))
            self.engine.spool.discard_diagnostic(self.engine.snapshot_store, session_id)
            self._log(
                f"Discarded diagnostic capture session {session_id}.",
                event="diagnostic_session_discarded",
                session_id=str(session_id),
            )
            return {"session_id": str(session_id), "discarded": True}
        if command == "release_snapshots":
            if payload:
                raise ValueError("release_snapshots does not accept payload fields.")
            self.engine.spool.release(self.engine.snapshot_store)
            self._log("Released acknowledged capture artifacts from the spool.", event="capture_artifacts_released")
            return {"released": True}
        if command == "set_simulator_control":
            if set(payload) != {"name", "enabled"}:
                raise ValueError("set_simulator_control requires only name and enabled.")
            if self._simulator_controls is None:
                raise RuntimeError("Simulator controls are not available for this acquisition source.")
            enabled = payload["enabled"]
            if not isinstance(enabled, bool):
                raise ValueError("Simulator control enabled value must be boolean.")
            self._simulator_controls.set_control(str(payload["name"]), enabled)
            return {"simulator": self._simulator_controls.status_value()}
        if command == "restore_simulator_controls":
            if payload:
                raise ValueError("restore_simulator_controls does not accept payload fields.")
            if self._simulator_controls is None:
                raise RuntimeError("Simulator controls are not available for this acquisition source.")
            self._simulator_controls.restore_nominal()
            return {"simulator": self._simulator_controls.status_value()}
        raise ValueError(f"Unknown acquisition command {command!r}.")

    def _find_snapshot(self, snapshot_id: UUID) -> SnapshotManifest:
        session = self.engine.spool.load()
        if session is None:
            raise ValueError("No capture session is available.")
        for stored in session.snapshots:
            if stored.manifest.snapshot_id == snapshot_id:
                return stored.manifest
        raise ValueError(f"Snapshot {snapshot_id} is not available.")

    def _status_value(self, *, include_snapshots: bool = True) -> dict[str, Any]:
        if include_snapshots:
            session = self.engine.spool.load()
            session_status = {"session": None if session is None else session.to_dict()}
        else:
            session_status = {"session_summary": self.engine.spool.summary()}
        return {
            "server_boot_id": str(self.engine.spool.server_boot_id),
            "source_kind": self.engine.source_kind,
            "source_id": self.engine.source_id,
            "capabilities": {
                "capture_purpose": True,
                "purge_snapshot": True,
                "discard_diagnostic_session": True,
                "simulator_controls": self._simulator_controls is not None,
                "asynchronous_control_writer": True,
                "pipeline_metrics": True,
                "compact_status": True,
                "finite_waveforms": self._waveforms is not None,
                **({"visa_discovery": True} if self._waveform_instruments is not None else {}),
            },
            "simulator": None if self._simulator_controls is None else self._simulator_controls.status_value(),
            "capture_active": self.engine.active,
            "waveform_capture": None if self._waveforms is None else self._waveforms.status(),
            "pipeline_metrics": self.engine.metrics.snapshot(),
        } | session_status

    @staticmethod
    def _command_result_for_log(result: dict[str, Any]) -> dict[str, Any]:
        """Keep recovery inventories in the RPC response, not every log record."""
        summary = dict(result)
        session = summary.get("session")
        if isinstance(session, dict) and isinstance(session.get("snapshots"), list):
            summary["session"] = {
                key: value for key, value in session.items() if key != "snapshots"
            } | {"snapshot_count": len(session["snapshots"])}
        if isinstance(summary.get("snapshots"), list):
            summary["snapshot_count"] = len(summary.pop("snapshots"))
        return summary

    def _emit_update(self, update: CaptureUpdate) -> None:
        for manifest in update.closed_snapshots:
            self._log(
                f"Closed snapshot {manifest.filename} with {manifest.pulse_count} pulse(s).",
                event="snapshot_closed",
                snapshot_id=str(manifest.snapshot_id),
                session_id=str(manifest.session_id),
                pulse_count=manifest.pulse_count,
                close_reason=manifest.close_reason.value,
            )
            self._send_control(
                {
                    "protocol_version": PROTOCOL_VERSION,
                    "type": "snapshot_closed",
                    "manifest": manifest.to_dict(),
                }
            )
        if update.report is not None:
            self._send_control(
                {
                    "protocol_version": PROTOCOL_VERSION,
                    "type": "pulse_report",
                    "report": update.report.to_dict(),
                }
            )
        if update.stop_reason is not None:
            self._log(f"Capture stop notification: {update.stop_reason}", event="capture_stop_notification")
            self._send_control(
                {
                    "protocol_version": PROTOCOL_VERSION,
                    "type": "capture_stopped",
                    "reason": update.stop_reason,
                }
            )

    def _handle_pipeline_update(self, update: CaptureUpdate) -> None:
        self._emit_update(update)
        if update.stop_reason is not None:
            self._log_pipeline_metrics(event="pipeline_metrics_final")

    def _log_pipeline_metrics(self, *, event: str) -> None:
        snapshot = self.engine.metrics.snapshot()
        self._log(
            f"Pipeline metrics: state={snapshot['state']}, counters={snapshot['counters']}.",
            level="DEBUG" if event == "pipeline_metrics_summary" else "INFO",
            event=event,
            pipeline_metrics=snapshot,
        )

    def _send_control(
        self,
        value: dict[str, Any],
        *,
        connection: socket.socket | None = None,
        generation: int | None = None,
    ) -> None:
        with self._control_lock:
            if connection is None:
                connection = self._control_connection
                generation = self._control_generation
            if (
                connection is not self._control_connection
                or generation != self._control_generation
                or (self._control_cancelled is not None and self._control_cancelled.is_set())
            ):
                return
        if connection is None:
            return
        try:
            self._control_outbox.put_nowait(
                _QueuedControlFrame(connection, generation, value, time.monotonic_ns())
            )
            self.engine.metrics.increment("control_frames_queued")
            if value.get("type") == "pulse_report":
                self.engine.metrics.increment("reports_queued")
            self.engine.metrics.observe_queue(
                "control",
                depth=self._control_outbox.qsize(),
                capacity=self.config.control_queue_capacity,
            )
        except queue.Full:
            self.engine.metrics.increment("control_queue_overflow")
            self._fail_control_transport(
                connection,
                generation,
                RuntimeError(
                    f"Control send queue reached its capacity of {self.config.control_queue_capacity} frame(s)."
                ),
            )

    def _fail_control_transport(
        self,
        connection: socket.socket,
        generation: int,
        error: Exception,
    ) -> None:
        reason = f"Control transport failed: {type(error).__name__}: {error}"
        if not self._cancel_control(connection, generation, reason):
            return
        self._log(
            f"Control transport failed: {type(error).__name__}: {error}",
            level="ERROR",
            event="control_response_send_failed",
            error=f"{type(error).__name__}: {error}",
        )

    def _log(self, message: str, *, level: str = "INFO", event: str | None = None, **data: Any) -> None:
        if level != "DEBUG":
            print(f"[EUV Acquisition Service] {message}", flush=True)
        if self._logger is not None:
            self._logger.log(
                message,
                level=level,
                l_type="ACQ",
                subsystem="EUV Acquisition Service",
                event=event,
                **data,
            )


@dataclass(frozen=True)
class ReportActivity:
    """Latest advancing pulse received locally, independent of processing backlog."""

    session_id: UUID
    sequence: int
    received_at_monotonic: float


class AcquisitionClient:
    def __init__(
        self,
        control_address: tuple[str, int],
        artifact_address: tuple[str, int],
        *,
        timeout_seconds: float = 5.0,
        start_timeout_seconds: float = 35.0,
        heartbeat_interval_seconds: float = 1.0,
    ) -> None:
        for name, value in (
            ("timeout_seconds", timeout_seconds),
            ("start_timeout_seconds", start_timeout_seconds),
            ("heartbeat_interval_seconds", heartbeat_interval_seconds),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be finite and positive.")
        self.control_address = control_address
        self.artifact_address = artifact_address
        self.timeout_seconds = timeout_seconds
        self.start_timeout_seconds = start_timeout_seconds
        self.heartbeat_interval_seconds = heartbeat_interval_seconds
        self._connection: socket.socket | None = None
        self._send_lock = threading.Lock()
        self._pending: dict[UUID, queue.Queue] = {}
        self._pending_lock = threading.Lock()
        self._reports: queue.Queue[dict[str, Any]] = queue.Queue()
        self._snapshots: queue.Queue[SnapshotManifest] = queue.Queue()
        self._stops: queue.Queue[str] = queue.Queue()
        self._closed = threading.Event()
        self._reader: threading.Thread | None = None
        self._last_heartbeat_monotonic = 0.0
        self._report_activity_lock = threading.Lock()
        self._report_session_id: UUID | None = None
        self._report_activity: ReportActivity | None = None

    def connect(self) -> None:
        if self._connection is not None:
            raise RuntimeError("Acquisition client is already connected.")
        connection = socket.create_connection(self.control_address, timeout=self.timeout_seconds)
        connection.settimeout(None)
        self._connection = connection
        self._reader = threading.Thread(target=self._read_loop, name="euv-client-reader", daemon=True)
        self._reader.start()

    def close(self) -> None:
        self._closed.set()
        with self._report_activity_lock:
            self._report_session_id = None
            self._report_activity = None
        connection = self._connection
        self._connection = None
        if connection is not None:
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            connection.close()
        if self._reader is not None:
            self._reader.join(timeout=2.0)

    def command(self, command: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        connection = self._connection
        if connection is None:
            raise RuntimeError("Acquisition client is not connected.")
        if command == "start_capture":
            # Establish the session before sending: reports may precede the
            # start response. Copy the payload so callers retain their input.
            payload = dict(payload or {})
            if payload.get("session_id") is None:
                payload["session_id"] = str(uuid4())
            session_id = UUID(str(payload["session_id"]))
            with self._report_activity_lock:
                self._report_session_id = session_id
                self._report_activity = None
        request_id = uuid4()
        response_queue: queue.Queue = queue.Queue(maxsize=1)
        with self._pending_lock:
            self._pending[request_id] = response_queue
        try:
            with self._send_lock:
                send_frame(connection, command_message(request_id, command, payload))
            timeout = self.start_timeout_seconds if command == "start_capture" else self.timeout_seconds
            deadline = time.monotonic() + timeout
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"Timed out waiting for {command} response.")
                try:
                    ok, result, error = response_queue.get(
                        timeout=min(remaining, self.heartbeat_interval_seconds)
                    )
                    break
                except queue.Empty:
                    if self._closed.is_set():
                        raise ConnectionError("Acquisition control connection closed while waiting for a response.")
                    self.heartbeat_if_due(self.heartbeat_interval_seconds)
            if not ok:
                if isinstance(error, Exception):
                    raise error
                raise RuntimeError(error)
            return result
        finally:
            with self._pending_lock:
                self._pending.pop(request_id, None)

    def heartbeat(self) -> None:
        if self._connection is None:
            raise RuntimeError("Acquisition client is not connected.")
        with self._send_lock:
            send_frame(self._connection, heartbeat_message())

    def heartbeat_if_due(self, interval_seconds: float = 1.0) -> bool:
        if interval_seconds <= 0:
            raise ValueError("heartbeat interval must be positive.")
        now = time.monotonic()
        if now - self._last_heartbeat_monotonic < interval_seconds:
            return False
        self.heartbeat()
        self._last_heartbeat_monotonic = now
        return True

    def get_report_activity(self, session_id: UUID) -> ReportActivity | None:
        """Return pulse receipt evidence for this session, never heartbeat traffic."""
        with self._report_activity_lock:
            activity = self._report_activity
            return activity if activity is not None and activity.session_id == session_id else None

    def _record_report_activity(self, value: dict[str, Any]) -> None:
        try:
            report = PulseReport.from_dict(value)
        except (KeyError, TypeError, ValueError, OverflowError):
            # Still queue the original report for the consumer's error handling;
            # malformed data must not keep the pulse-loss interlock satisfied.
            return
        with self._report_activity_lock:
            if report.session_id != self._report_session_id:
                return
            previous = self._report_activity
            if previous is not None and report.sequence <= previous.sequence:
                return
            self._report_activity = ReportActivity(
                report.session_id, report.sequence, time.monotonic()
            )

    def get_report(self, timeout: float | None = None) -> dict[str, Any]:
        return self._reports.get(timeout=timeout)

    def get_snapshot(self, timeout: float | None = None) -> SnapshotManifest:
        return self._snapshots.get(timeout=timeout)

    def get_stop_reason(self, timeout: float | None = None) -> str:
        return self._stops.get(timeout=timeout)

    def fetch_snapshot(self, snapshot_id: UUID, destination: str | Path) -> SnapshotManifest:
        with socket.create_connection(self.artifact_address, timeout=self.timeout_seconds) as connection:
            send_frame(
                connection,
                {
                    "protocol_version": PROTOCOL_VERSION,
                    "type": "artifact_request",
                    "snapshot_id": str(snapshot_id),
                },
            )
            return receive_artifact(connection, destination)

    def fetch_waveform(self, capture_id: UUID, destination: str | Path, *, progress=None):
        from euv_acquisition.waveform_transfer import receive_waveform_artifact
        def transferred(received, total):
            self.heartbeat_if_due(self.heartbeat_interval_seconds)
            if progress is not None:
                progress(received, total)
        with socket.create_connection(self.artifact_address, timeout=self.timeout_seconds) as connection:
            send_frame(connection, {"protocol_version": PROTOCOL_VERSION, "type": "waveform_artifact_request",
                                    "capture_id": str(capture_id)})
            return receive_waveform_artifact(connection, destination, progress=transferred)

    def _read_loop(self) -> None:
        connection = self._connection
        if connection is None:
            return
        try:
            while not self._closed.is_set():
                message = receive_frame(connection)
                if is_heartbeat(message):
                    continue
                message_type = message.get("type") if isinstance(message, dict) else None
                if message_type == "response":
                    request_id, ok, result, error = validate_response_message(message)
                    with self._pending_lock:
                        waiting = self._pending.get(request_id)
                    if waiting is not None:
                        waiting.put((ok, result, error))
                elif message_type == "pulse_report":
                    report = message.get("report")
                    if isinstance(report, dict):
                        self._record_report_activity(report)
                        self._reports.put(report)
                elif message_type == "snapshot_closed":
                    self._snapshots.put(SnapshotManifest.from_dict(message.get("manifest")))
                elif message_type == "capture_stopped":
                    reason = message.get("reason")
                    if isinstance(reason, str):
                        self._stops.put(reason)
        except (ConnectionError, OSError, ValueError):
            pass
        finally:
            self._closed.set()
            with self._pending_lock:
                pending = tuple(self._pending.values())
            for waiting in pending:
                try:
                    waiting.put_nowait((False, None, ConnectionError("Acquisition control connection closed.")))
                except queue.Full:
                    pass
