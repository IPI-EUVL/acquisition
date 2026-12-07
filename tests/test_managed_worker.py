import multiprocessing
import os
import socket
import time
from uuid import UUID, uuid4

import pytest

from euv_acquisition.managed_worker import ManagedWaveformWorker
from euv_acquisition.service import AcquisitionClient
from euv_acquisition.waveform_store import read_waveforms
from euv_acquisition.waveforms import WaveformCaptureConfig


def worker(spool, **kwargs):
    return ManagedWaveformWorker(backend="simulated", spool=spool, source_id="local-scope",
                                 shutdown_timeout_seconds=2, **kwargs)


def connected(local):
    client = AcquisitionClient(*local.start(), timeout_seconds=2)
    client.connect()
    return client


def capture(client):
    identity = str(uuid4())
    config = WaveformCaptureConfig((1, 2), 1e6, 20e-6, 2e-6, 4, 1.)
    client.command("waveform_start", {"capture_id": identity, "config": config.to_dict(), "count": 7})
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        state = client.command("waveform_status", {"capture_id": identity})
        if state["state"] != "capturing":
            assert state["state"] == "completed"
            return identity, state
        time.sleep(.01)
    pytest.fail("Local capture did not complete")


def test_spawned_worker_captures_all_waveforms_and_forwards_logs(tmp_path):
    logs = []
    local = worker(tmp_path / "spool", log=lambda message, **fields: logs.append((message, fields)))
    client = connected(local)
    try:
        assert local.status()["pid"] != os.getpid()
        status = client.command("status", {})
        assert status["source_kind"] == "simulated"
        assert status["source_id"] == "local-scope"
        identity, _ = capture(client)
        manifest = client.fetch_waveform(UUID(identity), tmp_path / "download")
        batch = read_waveforms(tmp_path / "download" / manifest.filename, manifest=manifest)
        assert batch.count == 7
        assert set(batch.channels) == {1, 2}
        assert batch.channels[1].shape == (7, 20)
        client.command("waveform_acknowledge", {"capture_id": identity})
    finally:
        client.close()
        local.close()
    assert local.status()["state"] == "stopped"
    assert any(fields.get("event") == "waveform_capture_finished" for _, fields in logs)
    local.close()


@pytest.mark.parametrize("crash", [False, True])
def test_retained_capture_survives_worker_shutdown_or_crash(tmp_path, crash):
    local = worker(tmp_path / "spool")
    client = connected(local)
    try:
        identity, saved = capture(client)
        client.close()
        if crash:
            local._process.terminate()
            local._process.join(timeout=5)
            assert local.status()["state"] == "failed"
            assert "unexpectedly" in local.status()["error"]
    finally:
        client.close()
        local.close()
    replacement = worker(tmp_path / "spool")
    client = connected(replacement)
    try:
        retained = client.command("status", {})["waveform_capture"]["captures"]
        assert len(retained) == 1
        assert retained[0]["capture_id"] == identity
        assert retained[0]["manifest"] == saved["manifest"]
        assert not client.command("status", {})["waveform_capture"]["active"]
        client.command("waveform_acknowledge", {"capture_id": identity})
    finally:
        client.close()
        replacement.close()


def test_worker_start_failure_is_reported_and_child_is_reaped(tmp_path):
    blocked = tmp_path / "not-a-directory"
    blocked.write_text("occupied")
    local = worker(blocked)
    with pytest.raises(RuntimeError, match="FileExistsError"):
        local.start()
    assert local.status()["state"] == "failed"
    assert local._process is None
    with pytest.raises(RuntimeError, match="new acquisition worker"):
        local.start()


def test_second_worker_cannot_open_the_same_spool(tmp_path):
    first, second = worker(tmp_path), worker(tmp_path)
    first.start()
    try:
        with pytest.raises(RuntimeError, match="owns this spool"):
            second.start()
        assert first.status()["state"] == "running"
    finally:
        first.close()
        second.close()


def _hung_worker(options, stop, ready, messages, shutdown_seconds):
    ready.send({"state": "running", "control_address": ("127.0.0.1", 1),
                "artifact_address": ("127.0.0.1", 2)})
    while True:
        time.sleep(.1)


def _never_ready_worker(options, stop, ready, messages, shutdown_seconds):
    while True:
        time.sleep(.1)


def test_startup_timeout_stops_child_and_preserves_failure_reason(tmp_path, monkeypatch):
    import euv_acquisition.managed_worker as managed
    monkeypatch.setattr(managed, "_serve_worker", _never_ready_worker)
    local = ManagedWaveformWorker(backend="simulated", spool=tmp_path, source_id="slow",
                                  startup_timeout_seconds=.2, shutdown_timeout_seconds=.1)
    with pytest.raises(RuntimeError, match="startup timed out"):
        local.start()
    assert local.status()["state"] == "failed"
    assert local._process is None


def test_shutdown_bounds_an_unresponsive_child(tmp_path, monkeypatch):
    import euv_acquisition.managed_worker as managed
    monkeypatch.setattr(managed, "_serve_worker", _hung_worker)
    local = ManagedWaveformWorker(backend="simulated", spool=tmp_path, source_id="hung",
                                  shutdown_timeout_seconds=.1)
    local.start()
    started = time.monotonic()
    local.close()
    assert time.monotonic() - started < 5
    assert local.status()["state"] == "failed"
    assert "cleanup timed out" in local.status()["error"]
    assert local._process is None


def _slow_capture_worker(options, stop, ready, messages, shutdown_seconds):
    import euv_acquisition.waveform_service as service
    from euv_acquisition.managed_worker import _serve_worker
    from euv_acquisition.waveforms import SimulatedWaveformSource
    service.waveform_factory = lambda *_args, **_kwargs: (
        lambda config: SimulatedWaveformSource(config, shot_interval_seconds=.05))
    _serve_worker(options, stop, ready, messages, shutdown_seconds)


def test_interrupted_capture_is_retained_failed_without_automatic_resume(tmp_path, monkeypatch):
    import euv_acquisition.managed_worker as managed
    monkeypatch.setattr(managed, "_serve_worker", _slow_capture_worker)
    local = worker(tmp_path)
    client = connected(local)
    identity = str(uuid4())
    config = WaveformCaptureConfig((1, 2), 1e6, 20e-6, 2e-6, 4, 1.)
    try:
        state = client.command("waveform_start", {"capture_id": identity, "config": config.to_dict(), "count": 500})
        assert state["state"] == "capturing"
        local._process.terminate()
        local._process.join(timeout=5)
    finally:
        client.close()
        local.close()
    monkeypatch.undo()
    replacement = worker(tmp_path)
    client = connected(replacement)
    try:
        status = client.command("status", {})["waveform_capture"]
        assert not status["active"]
        assert len(status["captures"]) == 1
        retained = status["captures"][0]
        assert retained["capture_id"] == identity
        assert retained["state"] == "failed"
        assert not retained["cleanup_confirmed"]
        assert "restarted" in retained["error"]
    finally:
        client.close()
        replacement.close()


def _abandon_worker(spool, reply):
    local = worker(spool)
    reply.send(local.start())
    reply.recv()
    os._exit(0)


def test_worker_exits_when_its_parent_dies(tmp_path):
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe()
    owner = context.Process(target=_abandon_worker, args=(str(tmp_path), child))
    owner.start()
    child.close()
    try:
        assert parent.poll(15)
        control, _ = parent.recv()
        parent.send("exit")
        owner.join(timeout=5)
        assert not owner.is_alive()
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            try:
                connection = socket.create_connection(control, timeout=.2)
                connection.close()
            except OSError:
                break
            time.sleep(.1)
        else:
            pytest.fail("Orphaned acquisition worker kept listening")
        # Reacquiring the spool proves its instrument-owning process exited.
        replacement = worker(tmp_path)
        try:
            replacement.start()
        finally:
            replacement.close()
    finally:
        if owner.is_alive():
            owner.terminate()
            owner.join(timeout=5)
        owner.close()
        parent.close()
