import time
import json
import threading
import socket
from collections import deque
from dataclasses import replace
from uuid import uuid4

import numpy as np
import pytest

import euv_acquisition.service as service_module
from euv_acquisition.models import CaptureConfig, CapturedPulse, SnapshotCloseReason
from euv_acquisition.service import AcquisitionClient, AcquisitionServer, ServiceConfig
from euv_acquisition.session import CaptureEngine, CaptureSessionManifest, CaptureSessionState, RotationConfig, SpoolRepository, StoredSnapshot
from euv_acquisition.simulator_controls import SimulatorFaultControls
from euv_acquisition.snapshot import SnapshotManifest, SnapshotStore


class _Logger:
    def __init__(self) -> None:
        self.records = []

    def log(self, message, **kwargs) -> None:
        self.records.append((message, kwargs))


class QueuePulseSource:
    def __init__(self, timestamps):
        self.capture_config = CaptureConfig(sample_rate_hz=1_000_000.0, window_seconds=4e-6, pretrigger_seconds=1e-6)
        self._timestamps = deque(timestamps)
        self._open = False
        self.captured_count = 0

    def open(self):
        self._open = True

    def capture(self):
        if not self._open or not self._timestamps:
            return None
        timestamp = self._timestamps.popleft()
        self.captured_count += 1
        return CapturedPulse(np.array([0.0, 0.2, 0.2, 0.0], dtype=np.float32), timestamp, timestamp)

    def close(self):
        self._open = False


def _server(
    tmp_path,
    *,
    timestamps=(1, 2),
    watchdog=5.0,
    logger=None,
    simulator_controls=None,
    control_queue_capacity=512,
    start=True,
    source=None,
):
    source = QueuePulseSource(timestamps) if source is None else source
    store = SnapshotStore(tmp_path / "spool")
    spool = SpoolRepository(tmp_path / "spool", server_boot_id=uuid4())
    engine = CaptureEngine(
        source,
        store,
        spool,
        source_kind="simulated",
        source_id="test",
        rotation=RotationConfig(pulse_limit=2, trigger_idle_seconds=100.0),
    )
    server = AcquisitionServer(
        engine,
        ServiceConfig(
            control_port=0,
            artifact_port=0,
            capture_poll_seconds=0.001,
            controller_watchdog_seconds=watchdog,
            control_queue_capacity=control_queue_capacity,
        ),
        logger=logger,
        simulator_controls=simulator_controls,
    )
    if start:
        server.start()
    return server


def test_service_streams_reports_transfers_artifact_and_releases_spool(tmp_path) -> None:
    server = _server(tmp_path)
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        session_id = uuid4()
        started = client.command("start_capture", {"session_id": str(session_id)})
        first = client.get_report(timeout=1.0)
        second = client.get_report(timeout=1.0)
        snapshot = client.get_snapshot(timeout=1.0)
        fetched = client.fetch_snapshot(snapshot.snapshot_id, tmp_path / "imported")
        client.command("acknowledge_snapshot", {"snapshot_id": str(snapshot.snapshot_id)})
        stopped = client.command("stop_capture", {"reason": "test complete"})
        client.command("release_snapshots")

        assert started["session_id"] == str(session_id)
        assert started["session"]["source_kind"] == "simulated"
        assert started["session"]["source_id"] == "test"
        assert [first["sequence"], second["sequence"]] == [0, 1]
        assert fetched == snapshot
        assert stopped["session"]["final_sequence"] == 1
        assert server.engine.spool.load() is None
    finally:
        client.close()
        server.close()


def test_slow_report_send_does_not_stall_capture(tmp_path, monkeypatch) -> None:
    server = _server(tmp_path, timestamps=())
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    send_started = threading.Event()
    release_send = threading.Event()
    real_send_frame = service_module.send_frame

    def slow_send_frame(connection, value):
        if value.get("type") == "pulse_report" and not send_started.is_set():
            send_started.set()
            release_send.wait(timeout=1.0)
        real_send_frame(connection, value)

    monkeypatch.setattr(service_module, "send_frame", slow_send_frame)
    try:
        client.command("start_capture", {"session_id": str(uuid4())})
        source = server.engine.source
        source._timestamps.extend(range(1, 9))

        assert send_started.wait(timeout=1.0)
        deadline = time.monotonic() + 0.5
        while source.captured_count < 8 and time.monotonic() < deadline:
            time.sleep(0.005)

        assert source.captured_count == 8
        release_send.set()
        reports = [client.get_report(timeout=1.0) for _ in range(8)]
        assert [report["sequence"] for report in reports] == list(range(8))
        client.command("stop_capture")
    finally:
        release_send.set()
        client.close()
        server.close()


def test_control_queue_overflow_aborts_intake_and_drains_accepted_pulses(
    tmp_path,
    monkeypatch,
) -> None:
    logger = _Logger()
    server = _server(
        tmp_path,
        timestamps=(),
        logger=logger,
        control_queue_capacity=1,
    )
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    send_started = threading.Event()
    release_send = threading.Event()
    real_send_frame = service_module.send_frame

    def blocking_send_frame(connection, value):
        if (
            threading.current_thread().name == "euv-control-writer"
            and service_module.is_heartbeat(value)
            and not send_started.is_set()
        ):
            send_started.set()
            release_send.wait(timeout=1.0)
        real_send_frame(connection, value)

    try:
        client.command("start_capture", {"session_id": str(uuid4())})
        monkeypatch.setattr(service_module, "send_frame", blocking_send_frame)
        client.heartbeat()
        assert send_started.wait(timeout=1.0)
        server.engine.source._timestamps.extend(range(1, 9))
        deadline = time.monotonic() + 2.0
        while server.pipeline.active and time.monotonic() < deadline:
            time.sleep(0.005)

        assert server.pipeline.active is False
        metrics = server.engine.metrics.snapshot()
        accepted = metrics["counters"]["accepted"]
        assert metrics["counters"]["control_queue_overflow"] == 1
        assert metrics["counters"]["persisted"] == accepted
        assert metrics["terminal_error"].startswith("Control transport failed: RuntimeError:")
        session = server.engine.spool.load()
        assert session.state is CaptureSessionState.STOPPED
        assert session.final_sequence == accepted - 1
        failures = [record for record in logger.records if record[1].get("event") == "control_response_send_failed"]
        assert len(failures) == 1
    finally:
        release_send.set()
        client.close()
        server.close()


def test_control_send_failure_aborts_intake_and_drains_accepted_pulses(
    tmp_path,
    monkeypatch,
) -> None:
    logger = _Logger()
    server = _server(tmp_path, timestamps=(), logger=logger)
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    real_send_frame = service_module.send_frame

    def failing_send_frame(connection, value):
        if (
            threading.current_thread().name == "euv-control-writer"
            and value.get("type") == "pulse_report"
        ):
            raise OSError("send fixture failed")
        real_send_frame(connection, value)

    try:
        client.command("start_capture", {"session_id": str(uuid4())})
        monkeypatch.setattr(service_module, "send_frame", failing_send_frame)
        server.engine.source._timestamps.extend(range(1, 9))

        deadline = time.monotonic() + 2.0
        while server.pipeline.active and time.monotonic() < deadline:
            time.sleep(0.005)

        assert server.pipeline.active is False
        metrics = server.engine.metrics.snapshot()
        accepted = metrics["counters"]["accepted"]
        assert metrics["counters"]["persisted"] == accepted
        assert metrics["terminal_error"] == "Control transport failed: OSError: send fixture failed"
        session = server.engine.spool.load()
        assert session.state is CaptureSessionState.STOPPED
        assert session.final_sequence == accepted - 1
        failures = [record for record in logger.records if record[1].get("event") == "control_response_send_failed"]
        assert len(failures) == 1
    finally:
        client.close()
        server.close()


def test_control_writer_discards_frames_from_stale_connection_generations(
    tmp_path,
    monkeypatch,
) -> None:
    server = _server(tmp_path, timestamps=(), start=False)
    stale_connection = object()
    current_connection = object()
    server._control_connection = current_connection
    server._control_generation = 2
    server._control_outbox.put_nowait(
        service_module._QueuedControlFrame(
            stale_connection,
            1,
            {"type": "pulse_report", "report": {}},
            time.monotonic_ns(),
        )
    )
    sent = []
    monkeypatch.setattr(service_module, "send_frame", lambda connection, value: sent.append((connection, value)))

    server._stop.set()
    server._write_control()

    assert sent == []
    assert server._control_connection is current_connection
    assert server._control_generation == 2
    assert server._control_outbox.empty()


def test_service_watchdog_stops_capture_without_heartbeats(tmp_path) -> None:
    server = _server(tmp_path, timestamps=(1,), watchdog=0.05)
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        client.command("start_capture", {"session_id": str(uuid4())})
        client.get_report(timeout=1.0)
        assert client.get_stop_reason(timeout=1.0) == "Controlling client heartbeat timed out."
        status = client.command("status")
        assert status["capture_active"] is False
        assert status["session"]["state"] == "stopped"
    finally:
        client.close()
        server.close()


class _GatedOpenSource(QueuePulseSource):
    def __init__(self):
        super().__init__(())
        self.open_entered = threading.Event()
        self.release_open = threading.Event()
        self.open_calls = 0

    def open(self):
        self.open_calls += 1
        self.open_entered.set()
        if not self.release_open.wait(3):
            raise TimeoutError("Test did not release source.open")
        super().open()


def _wait_for(predicate, timeout=2):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError("Timed out waiting for test condition")
        time.sleep(0.005)


def _receive_response(connection, request_id):
    while True:
        frame = service_module.receive_frame(connection)
        if frame.get("type") == "response" and frame.get("request_id") == str(request_id):
            return service_module.validate_response_message(frame)


def test_slow_start_keeps_receiving_heartbeats_and_uses_start_deadline(tmp_path) -> None:
    source = _GatedOpenSource()
    server = _server(tmp_path, source=source, watchdog=0.08)
    client = AcquisitionClient(
        server.control_address, server.artifact_address,
        timeout_seconds=0.05, start_timeout_seconds=2,
        heartbeat_interval_seconds=0.01,
    )
    client.connect()
    results = []
    errors = []

    def start():
        try:
            results.append(client.command("start_capture", {"session_id": str(uuid4())}))
        except Exception as exc:
            errors.append(exc)

    starter = threading.Thread(target=start)
    try:
        starter.start()
        assert source.open_entered.wait(1)
        time.sleep(0.25)  # Longer than both the ordinary RPC timeout and watchdog.
        assert starter.is_alive()
        assert server.pipeline.active and not server.pipeline.stopping
        source.release_open.set()
        starter.join(1)
        assert not starter.is_alive()
        assert errors == []
        assert results[0]["capture_active"] is True
        client.command("stop_capture")
    finally:
        source.release_open.set()
        client.close()
        starter.join(1)
        server.close()


def test_missing_heartbeat_during_start_aborts_instead_of_acknowledging_start(tmp_path) -> None:
    source = _GatedOpenSource()
    server = _server(tmp_path, source=source, watchdog=0.05)
    connection = socket.create_connection(server.control_address, timeout=2)
    request_id = uuid4()
    try:
        service_module.send_frame(connection, service_module.command_message(
            request_id, "start_capture", {"session_id": str(uuid4()), "purpose": "diagnostic"}
        ))
        assert source.open_entered.wait(1)
        _wait_for(lambda: server.pipeline.stopping)
        source.release_open.set()
        _, ok, _, error = _receive_response(connection, request_id)
        assert not ok
        assert "heartbeat" in error.lower()
        assert not server.pipeline.active
        assert source.captured_count == 0
    finally:
        source.release_open.set()
        connection.close()
        server.close()


def test_queued_commands_remain_serialized_while_reader_handles_heartbeats(tmp_path) -> None:
    source = _GatedOpenSource()
    server = _server(tmp_path, source=source)
    connection = socket.create_connection(server.control_address, timeout=2)
    start_id, status_id = uuid4(), uuid4()
    try:
        service_module.send_frame(connection, service_module.command_message(
            start_id, "start_capture", {"session_id": str(uuid4()), "purpose": "diagnostic"}
        ))
        assert source.open_entered.wait(1)
        service_module.send_frame(connection, service_module.command_message(status_id, "status", {}))
        service_module.send_frame(connection, service_module.heartbeat_message())
        # A heartbeat overtakes the queued status, but commands cannot overtake
        # the pending start or observe it as successfully started prematurely.
        assert service_module.is_heartbeat(service_module.receive_frame(connection))
        source.release_open.set()
        first = service_module.receive_frame(connection)
        second = service_module.receive_frame(connection)
        assert service_module.validate_response_message(first)[0] == start_id
        assert service_module.validate_response_message(second)[0] == status_id
        assert first["ok"] and second["ok"]
    finally:
        source.release_open.set()
        connection.close()
        server.close()


def test_disconnect_cancels_start_and_discards_queued_commands_before_reconnect(tmp_path) -> None:
    source = _GatedOpenSource()
    server = _server(tmp_path, source=source)
    connection = socket.create_connection(server.control_address, timeout=2)
    session_id = uuid4()
    replacement = None
    try:
        service_module.send_frame(connection, service_module.command_message(
            uuid4(), "start_capture", {"session_id": str(session_id), "purpose": "diagnostic"}
        ))
        assert source.open_entered.wait(1)
        # This command must never execute after the current controller disconnects.
        service_module.send_frame(connection, service_module.command_message(
            uuid4(), "start_capture", {"session_id": str(uuid4()), "purpose": "diagnostic"}
        ))
        connection.shutdown(socket.SHUT_RDWR)
        connection.close()
        _wait_for(lambda: server.pipeline.stopping)
        rejected = socket.create_connection(server.control_address, timeout=2)
        try:
            assert service_module.receive_frame(rejected)["type"] == "error"
        finally:
            rejected.close()
        source.release_open.set()
        _wait_for(lambda: server._control_connection is None)
        assert not server.pipeline.active
        assert source.open_calls == 1
        assert source.captured_count == 0
        replacement = AcquisitionClient(server.control_address, server.artifact_address)
        replacement.connect()
        status = replacement.command("status")
        assert status["session"]["session_id"] == str(session_id)
        assert status["session"]["state"] == "stopped"
        replacement.command("discard_diagnostic_session", {"session_id": str(session_id)})
        next_session = uuid4()
        result = replacement.command("start_capture", {"session_id": str(next_session)})
        assert result["session_id"] == str(next_session)
        assert source.open_calls == 2
        replacement.command("stop_capture")
    finally:
        source.release_open.set()
        connection.close()
        if replacement is not None:
            replacement.close()
        server.close()


def test_disconnect_before_begin_session_cannot_leave_capture_running(tmp_path, monkeypatch) -> None:
    source = _GatedOpenSource()
    server = _server(tmp_path, source=source)
    connection = socket.create_connection(server.control_address, timeout=2)
    entered_handler = threading.Event()
    release_handler = threading.Event()
    original_handler = server._handle_command

    def delayed_handler(command, payload):
        if command == "start_capture":
            entered_handler.set()
            assert release_handler.wait(3)
        return original_handler(command, payload)

    monkeypatch.setattr(server, "_handle_command", delayed_handler)
    try:
        service_module.send_frame(connection, service_module.command_message(
            uuid4(), "start_capture", {"session_id": str(uuid4()), "purpose": "diagnostic"}
        ))
        assert entered_handler.wait(1)
        assert not server.pipeline.active
        connection.shutdown(socket.SHUT_RDWR)
        connection.close()
        _wait_for(lambda: server._control_cancelled.is_set())
        release_handler.set()
        assert source.open_entered.wait(1)
        _wait_for(lambda: server.pipeline.stopping)
        source.release_open.set()
        _wait_for(lambda: server._control_connection is None)
        assert not server.pipeline.active
        assert source.captured_count == 0
    finally:
        release_handler.set()
        source.release_open.set()
        connection.close()
        server.close()


def test_failed_source_open_returns_error_and_allows_clean_retry(tmp_path) -> None:
    class FailingOnceSource(QueuePulseSource):
        def __init__(self):
            super().__init__(())
            self.attempts = 0

        def open(self):
            self.attempts += 1
            if self.attempts == 1:
                raise RuntimeError("Startup fixture failed")
            super().open()

    source = FailingOnceSource()
    server = _server(tmp_path, source=source)
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    first_id = uuid4()
    try:
        with pytest.raises(RuntimeError, match="Startup fixture failed"):
            client.command("start_capture", {"session_id": str(first_id), "purpose": "diagnostic"})
        assert not server.pipeline.active
        client.command("discard_diagnostic_session", {"session_id": str(first_id)})
        assert client.command("start_capture", {"session_id": str(uuid4())})["capture_active"] is True
        client.command("stop_capture")
        assert source.attempts == 2
    finally:
        client.close()
        server.close()


@pytest.mark.parametrize("origin", ["disconnect", "monitor"])
def test_old_owner_abort_is_applied_before_ownership_can_be_released(tmp_path, monkeypatch, origin) -> None:
    class FakeConnection:
        def shutdown(self, _how):
            pass

        def close(self):
            pass

    server = _server(tmp_path, timestamps=(), start=False)
    old_connection = FakeConnection()
    server._control_connection = old_connection
    server._control_generation = 1
    server._control_cancelled = threading.Event()
    server._control_worker_done = threading.Event()
    server._control_worker_done.set()
    abort_entered = threading.Event()
    release_abort = threading.Event()
    release_attempted = threading.Event()
    release_finished = threading.Event()
    original_abort = server.pipeline.request_abort

    def gated_abort(reason):
        abort_entered.set()
        assert release_abort.wait(3)
        return original_abort(reason)

    monkeypatch.setattr(server.pipeline, "request_abort", gated_abort)
    if origin == "monitor":
        server.engine.begin_session(uuid4())
        server._control_cancelled.set()
        server._control_abort_reason = "Old controller disconnected."
        aborter = threading.Thread(target=server._capture_loop)
    else:
        aborter = threading.Thread(target=server._cancel_control, args=(old_connection, 1, "Old controller disconnected."))

    def release_owner():
        release_attempted.set()
        server._release_cancelled_control()
        release_finished.set()

    releaser = threading.Thread(target=release_owner)
    try:
        aborter.start()
        assert abort_entered.wait(1)
        if origin == "monitor":
            # Simulate old capture finishing between the monitor's decision and
            # its abort request. A replacement must still not acquire ownership.
            server.engine.finalize_session("Old capture finished.")
        releaser.start()
        assert release_attempted.wait(1)
        assert not release_finished.wait(0.1)
        assert server._control_connection is old_connection
        server._stop.set()
        release_abort.set()
        aborter.join(1)
        releaser.join(1)
        assert not aborter.is_alive() and not releaser.is_alive()
        assert server._control_connection is None
    finally:
        server._stop.set()
        release_abort.set()
        aborter.join(1)
        if releaser.ident is not None:
            releaser.join(1)
        server.close()


def test_owner_is_retained_until_old_terminal_notifications_finish(tmp_path, monkeypatch) -> None:
    server = _server(tmp_path, timestamps=())
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    callback_entered = threading.Event()
    release_callback = threading.Event()
    original_emit = server._emit_update
    replacement = None

    def gated_emit(update):
        if update.stop_reason is not None:
            callback_entered.set()
            assert release_callback.wait(3)
        original_emit(update)

    monkeypatch.setattr(server, "_emit_update", gated_emit)
    try:
        client.command("start_capture", {"session_id": str(uuid4())})
        server.pipeline.request_abort("Terminal notification fixture")
        assert callback_entered.wait(1)
        assert not server.pipeline.active
        client.close()
        _wait_for(lambda: server._control_worker_done.is_set())
        assert not server.pipeline.cleanup_complete
        rejected = socket.create_connection(server.control_address, timeout=2)
        try:
            assert service_module.receive_frame(rejected)["type"] == "error"
        finally:
            rejected.close()
        release_callback.set()
        _wait_for(lambda: server._control_connection is None)
        replacement = AcquisitionClient(server.control_address, server.artifact_address)
        replacement.connect()
        assert replacement.command("status")["capture_active"] is False
        assert replacement._stops.empty()
    finally:
        release_callback.set()
        client.close()
        if replacement is not None:
            replacement.close()
        server.close()


def test_service_heartbeat_keeps_capture_alive(tmp_path) -> None:
    server = _server(tmp_path, timestamps=(), watchdog=0.05)
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        client.command("start_capture", {"session_id": str(uuid4())})
        for _ in range(3):
            time.sleep(0.02)
            client.heartbeat()
        assert client.command("status")["capture_active"] is True
        client.command("stop_capture")
    finally:
        client.close()
        server.close()


def test_client_rate_limited_heartbeat_keeps_capture_alive(tmp_path) -> None:
    server = _server(tmp_path, timestamps=(), watchdog=0.05)
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        client.command("start_capture", {"session_id": str(uuid4())})
        for _ in range(3):
            time.sleep(0.02)
            client.heartbeat_if_due(0.01)
        assert client.command("status")["capture_active"] is True
        client.command("stop_capture")
    finally:
        client.close()
        server.close()


def test_service_logs_control_command_lifecycle(tmp_path) -> None:
    logger = _Logger()
    server = _server(tmp_path, timestamps=(), logger=logger)
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        client.command("start_capture", {"session_id": str(uuid4())})
        client.command("stop_capture", {"reason": "logging fixture"})
    finally:
        client.close()
        server.close()

    events = [record[1].get("event") for record in logger.records]
    assert "control_command_received" in events
    assert "capture_started" in events
    assert "capture_stopped" in events
    assert "control_command_completed" in events


def test_service_logs_routine_status_and_metric_summaries_at_debug(tmp_path) -> None:
    logger = _Logger()
    server = _server(tmp_path, timestamps=(), logger=logger)
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        client.command("status")
        server._log_pipeline_metrics(event="pipeline_metrics_summary")
    finally:
        client.close()
        server.close()

    status_records = [
        record
        for record in logger.records
        if record[1].get("command") == "status"
    ]
    assert len(status_records) == 2
    assert all(record[1]["level"] == "DEBUG" for record in status_records)
    metric_record = next(
        record
        for record in logger.records
        if record[1].get("event") == "pipeline_metrics_summary"
    )
    assert metric_record[1]["level"] == "DEBUG"


def test_service_reports_capabilities_and_defaults_capture_to_experiment(tmp_path) -> None:
    server = _server(tmp_path, timestamps=())
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        status = client.command("status")
        started = client.command("start_capture", {"session_id": str(uuid4())})

        assert status["source_kind"] == "simulated"
        assert status["source_id"] == "test"
        assert status["capabilities"] == {
            "capture_purpose": True,
            "purge_snapshot": True,
            "discard_diagnostic_session": True,
            "simulator_controls": False,
            "asynchronous_control_writer": True,
            "pipeline_metrics": True,
            "compact_status": True,
            "finite_waveforms": False,
        }
        assert status["simulator"] is None
        assert status["pipeline_metrics"]["schema_version"] == 1
        assert status["pipeline_metrics"]["state"] == "idle"
        assert started["session"]["purpose"] == "experiment"
        client.command("stop_capture")
    finally:
        client.close()
        server.close()


def test_compact_status_is_bounded_and_full_status_preserves_recovery_inventory(tmp_path) -> None:
    logger = _Logger()
    server = _server(tmp_path, timestamps=(), logger=logger)
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        empty = client.command("status", {"include_snapshots": False})
        assert "session" not in empty
        assert empty["session_summary"] is None
        session = server.engine.spool.begin(uuid4(), "simulated", "test", 1)
        snapshots = []
        for i in range(500):
            snapshot_id = uuid4()
            snapshots.append(StoredSnapshot(SnapshotManifest(
                snapshot_id, session.session_id, f"snap_{snapshot_id}.h5", 100, "0" * 64,
                i * 250, i * 250 + 249, 250, SnapshotCloseReason.PULSE_LIMIT, i, i + 1,
            ), acknowledged=i < 499))
        expected = server.engine.spool._write(replace(session, snapshots=tuple(snapshots)))
        compact = client.command("status", {"include_snapshots": False})
        full = client.command("status")
        explicit_full = client.command("status", {"include_snapshots": True})
        assert compact["session_summary"]["snapshot_count"] == 500
        assert compact["session_summary"]["acknowledged_snapshot_count"] == 499
        assert compact["session_summary"]["unacknowledged_snapshot_count"] == 1
        assert "snapshots" not in compact["session_summary"]
        assert "session" not in compact
        assert CaptureSessionManifest.from_dict(full["session"]) == expected
        assert explicit_full["session"] == full["session"]
        assert len(json.dumps(compact)) * 10 < len(json.dumps(full))
        logged_results = [data["result"] for _, data in logger.records
                          if data.get("command") == "status" and "result" in data]
        assert all("snapshots" not in result.get("session", {}) for result in logged_results)
        assert any(result.get("session", {}).get("snapshot_count") == 500 for result in logged_results)
    finally:
        client.close()
        server.close()


@pytest.mark.parametrize("payload", [{"unknown": True}, {"include_snapshots": 0}, {"include_snapshots": "false"}])
def test_status_rejects_invalid_compact_requests(tmp_path, payload) -> None:
    server = _server(tmp_path, timestamps=(), start=False)
    with pytest.raises(ValueError):
        server._handle_command("status", payload)


def test_service_purges_and_discards_diagnostic_artifacts(tmp_path) -> None:
    server = _server(tmp_path, timestamps=(1,))
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        session_id = uuid4()
        client.command("start_capture", {"session_id": str(session_id), "purpose": "diagnostic"})
        client.get_report(timeout=1.0)
        client.command("flush_snapshot")
        snapshot = client.get_snapshot(timeout=1.0)
        client.fetch_snapshot(snapshot.snapshot_id, tmp_path / "received")
        client.command("acknowledge_snapshot", {"snapshot_id": str(snapshot.snapshot_id)})
        client.command("purge_snapshot", {"snapshot_id": str(snapshot.snapshot_id)})
        client.command("stop_capture", {"reason": "diagnostic complete"})
        discarded = client.command("discard_diagnostic_session", {"session_id": str(session_id)})

        assert discarded["discarded"] is True
        assert server.engine.spool.load() is None
        assert not server.engine.snapshot_store.path_for(snapshot).exists()
    finally:
        client.close()
        server.close()


def test_service_routes_controls_only_to_simulator_provider(tmp_path) -> None:
    controls = SimulatorFaultControls()
    server = _server(tmp_path / "simulator", timestamps=(), simulator_controls=controls)
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        status = client.command("status")
        changed = client.command("set_simulator_control", {"name": "pll_locked", "enabled": False})
        restored = client.command("restore_simulator_controls")

        assert status["capabilities"]["simulator_controls"] is True
        assert changed["simulator"]["pll_locked"] is False
        assert changed["simulator"]["effective_euv_transmitting"] is False
        assert restored["simulator"]["pll_locked"] is True
        with __import__("pytest").raises(RuntimeError, match="Unknown simulator control"):
            client.command("set_simulator_control", {"name": "physical_laser", "enabled": True})
        with __import__("pytest").raises(RuntimeError, match="boolean"):
            client.command("set_simulator_control", {"name": "pll_locked", "enabled": 1})
    finally:
        client.close()
        server.close()

    hardware = _server(tmp_path / "hardware", timestamps=())
    hardware_client = AcquisitionClient(hardware.control_address, hardware.artifact_address)
    hardware_client.connect()
    try:
        with __import__("pytest").raises(RuntimeError, match="not available"):
            hardware_client.command("set_simulator_control", {"name": "pll_locked", "enabled": False})
    finally:
        hardware_client.close()
        hardware.close()
