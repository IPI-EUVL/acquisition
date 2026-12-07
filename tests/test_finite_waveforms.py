import threading
import time
from uuid import uuid4

import h5py
import numpy as np
import pytest

from euv_acquisition.finite_capture import FiniteCaptureManager
from euv_acquisition.service import AcquisitionClient
from euv_acquisition.waveform_service import build_server
from euv_acquisition.waveform_store import read_waveforms
from euv_acquisition.waveforms import SimulatedWaveformSource, WaveformBatch, WaveformCaptureConfig, WaveformCaptureError


def config(**changes):
    return WaveformCaptureConfig(**(dict(channels=(1, 2), sample_rate_hz=1e6, window_seconds=20e-6,
        pretrigger_seconds=2e-6, trigger_channel=4, trigger_level_volts=1., timeout_seconds=2.) | changes))


def wait_done(manager, capture_id):
    deadline = time.monotonic() + 3
    while manager.active and time.monotonic() < deadline:
        time.sleep(.005)
    assert not manager.active
    return manager.status(capture_id)


def test_complete_batch_retains_every_channel_and_sample(tmp_path):
    manager = FiniteCaptureManager(tmp_path, SimulatedWaveformSource, source_kind="simulated", source_id="test")
    identity = uuid4()
    manager.start(identity, config().to_dict(), 7)
    status = wait_done(manager, identity)
    assert status["state"] == "completed"
    manifest, path = manager.artifact(identity)
    batch = read_waveforms(path, manifest=manifest)
    assert batch.count == 7
    assert set(batch.channels) == {1, 2}
    assert batch.channels[1].shape == (7, 20)
    assert batch.metadata["source_id"] == "test"
    with h5py.File(path) as saved:
        assert saved["channels/1"].compression is None
        assert saved["channels/2"].dtype == np.dtype("float32")
    with pytest.raises(RuntimeError, match="retained"):
        manager.start(uuid4(), config().to_dict(), 2)
    restarted = FiniteCaptureManager(tmp_path, SimulatedWaveformSource, source_kind="simulated", source_id="test")
    assert restarted.status(identity)["manifest"] == status["manifest"]
    restarted.acknowledge(identity)
    assert not path.exists()


def test_cancel_preserves_partial_capture_and_close(tmp_path):
    manager = FiniteCaptureManager(tmp_path, lambda c: SimulatedWaveformSource(c, shot_interval_seconds=.02),
                                   source_kind="simulated", source_id="test")
    identity = uuid4()
    manager.start(identity, config().to_dict(), 500)
    time.sleep(.06)
    manager.stop(identity)
    status = wait_done(manager, identity)
    assert status["state"] == "cancelled"
    manifest, path = manager.artifact(identity)
    assert 0 < read_waveforms(path, manifest=manifest).count < 500


def test_waveform_batch_keeps_float64_and_requires_matching_shapes():
    samples = np.array([[1.00000000001, 1.00000000002]], dtype=np.float64)
    batch = WaveformBatch({2: samples}, np.array([0., 1.]), np.array([1]), {})
    assert batch.channels[2].dtype == np.dtype("float64")
    assert batch.channels[2][0, 0] != batch.channels[2][0, 1]
    with pytest.raises(ValueError, match="shape"):
        WaveformBatch({2: samples}, np.array([0., 1., 2.]), np.array([1]), {})
    with pytest.raises(ValueError, match="channel"):
        WaveformBatch({2.0: samples}, np.array([0., 1.]), np.array([1]), {})
    with pytest.raises(ValueError, match="timestamps"):
        WaveformBatch({2: samples}, np.array([0., 1.]), np.array([2**63], dtype=np.uint64), {})


@pytest.mark.parametrize("changes", [dict(channels=(1, 1)), dict(sample_rate_hz=float("nan")),
    dict(pretrigger_seconds=1), dict(trigger_channel=5), dict(trigger_channel=1.0), dict(trigger_slope="both")])
def test_invalid_configuration_rejected(changes):
    with pytest.raises(ValueError):
        config(**changes)


def test_service_finite_capture_uses_existing_connection_and_artifact_port(tmp_path):
    server = build_server(backend="simulated", spool=tmp_path / "spool", source_id="finite-test",
                          control_port=0, artifact_port=0)
    server.start()
    client = AcquisitionClient(server.control_address, server.artifact_address, timeout_seconds=2)
    client.connect()
    try:
        assert client.command("status")["capabilities"]["finite_waveforms"]
        identity = uuid4()
        client.command("waveform_start", {"capture_id": str(identity), "config": config().to_dict(), "count": 5})
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            status = client.command("waveform_status", {"capture_id": str(identity)})
            if status["state"] != "capturing":
                break
            time.sleep(.01)
        assert status["state"] == "completed", status
        with pytest.raises(RuntimeError, match="retained"):
            client.command("start_capture", {"session_id": str(uuid4())})
        manifest = client.fetch_waveform(identity, tmp_path / "received")
        batch = read_waveforms(tmp_path / "received" / manifest.filename, manifest=manifest)
        assert batch.count == 5 and set(batch.channels) == {1, 2}
        client.command("waveform_acknowledge", {"capture_id": str(identity)})
        assert client.command("status")["waveform_capture"]["captures"] == []
    finally:
        client.close()
        server.close()


def test_failed_capture_keeps_partial_data_and_failure_reason(tmp_path):
    class Failing(SimulatedWaveformSource):
        def capture(self, count, cancel_event):
            raise WaveformCaptureError("trigger failed", super().capture(2, cancel_event))
    manager = FiniteCaptureManager(tmp_path, Failing, source_kind="simulated", source_id="test")
    identity = uuid4()
    manager.start(identity, config().to_dict(), 5)
    status = wait_done(manager, identity)
    assert status["state"] == "failed" and status["error"] == "trigger failed"
    manifest, path = manager.artifact(identity)
    assert read_waveforms(path, manifest=manifest).count == 2


def test_cleanup_failure_blocks_acknowledgement_until_explicit_recovery(tmp_path):
    class FailingClose(SimulatedWaveformSource):
        failed = False
        def close(self):
            if not FailingClose.failed:
                FailingClose.failed = True
                raise RuntimeError("USB disconnect")
            super().close()
    manager = FiniteCaptureManager(tmp_path, FailingClose, source_kind="simulated", source_id="test")
    identity = uuid4()
    manager.start(identity, config().to_dict(), 2)
    status = wait_done(manager, identity)
    assert status["state"] == "failed" and not status["cleanup_confirmed"]
    with pytest.raises(RuntimeError, match="cleanup"):
        manager.acknowledge(identity)
    assert manager.recover(identity)["cleanup_confirmed"]
    assert manager.artifact(identity)[1].exists()
    manager.acknowledge(identity)


def test_service_disconnect_cancels_finite_capture_and_retains_partial_artifact(tmp_path):
    server = build_server(backend="simulated", spool=tmp_path / "spool", source_id="test",
                          control_port=0, artifact_port=0)
    server._waveforms._factory = lambda c: SimulatedWaveformSource(c, shot_interval_seconds=.01)
    server.start()
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    identity = uuid4()
    try:
        client.command("waveform_start", {"capture_id": str(identity), "config": config().to_dict(), "count": 500})
        time.sleep(.04)
        client.close()
        status = wait_done(server._waveforms, identity)
        assert status["state"] == "cancelled" and status["cleanup_confirmed"]
        manifest, path = server._waveforms.artifact(identity)
        assert 0 < read_waveforms(path, manifest=manifest).count < 500
    finally:
        client.close()
        server.close()


def test_published_artifact_without_manifest_cannot_be_discarded(tmp_path, monkeypatch):
    import euv_acquisition.finite_capture as module
    original = module.write_waveforms
    def fail_after_publish(*args, **kwargs):
        original(*args, **kwargs)
        raise OSError("manifest creation failed")
    monkeypatch.setattr(module, "write_waveforms", fail_after_publish)
    manager = FiniteCaptureManager(tmp_path, SimulatedWaveformSource, source_kind="simulated", source_id="test")
    identity = uuid4()
    manager.start(identity, config().to_dict(), 2)
    status = wait_done(manager, identity)
    assert status["manifest"] is None and status["state"] == "failed"
    with pytest.raises(RuntimeError, match="unindexed"):
        manager.acknowledge(identity)
    recovered = manager.recover(identity)
    assert recovered["manifest"]["count"] == 2
    assert manager.artifact(identity)[1].exists()


def test_repeated_start_and_acknowledgement_are_idempotent(tmp_path):
    manager = FiniteCaptureManager(tmp_path, SimulatedWaveformSource, source_kind="simulated", source_id="test")
    identity = uuid4()
    manager.start(identity, config().to_dict(), 2)
    status = wait_done(manager, identity)
    assert manager.start(identity, config().to_dict(), 2) == status
    with pytest.raises(ValueError, match="different settings"):
        manager.start(identity, config().to_dict(), 3)
    first = manager.acknowledge(identity)
    assert manager.acknowledge(identity) == first
