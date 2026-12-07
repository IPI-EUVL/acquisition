import threading
from functools import partial
from uuid import uuid4

import numpy as np
import pytest

from euv_acquisition.sources.mxo import MxoWaveformSource
from euv_acquisition.waveforms import WaveformCaptureError, validate_averaging_metadata
from test_mxo_source import FakeScope, Manager, config, source


class AveragingScope(FakeScope):
    def __init__(self, *, confirmed=500, esr=(0, 1)):
        super().__init__(esr=esr)
        self.identity = "Rohde&Schwarz,MXO44,123456,2.9.2.2"
        self.confirmed_after_arm = confirmed
        self.average_count = 93

    def write(self, command):
        super().write(command)
        if command == "DISPlay:CLR":
            self.average_count = 0
        if command == "SINGle;*OPC":
            self.average_count = self.confirmed_after_arm

    def query(self, command):
        if command == "ACQuire:AVERage?":
            self.commands.append(command)
            return str(self.average_count)
        return super().query(command)


def averaged(**changes):
    return config(**(dict(waveform_mode="average", averaging_count=500) | changes))


def test_average_downloads_one_float64_result_per_channel_without_history():
    cfg = averaged()
    device, scope, _manager = source(AveragingScope(), cfg)
    scope.samples[0, 1] = np.linspace(1.00000000001, 1.00000000002, 1000)
    batch = device.capture(1, threading.Event())
    assert batch.count == 1
    assert batch.channels[1].dtype == np.dtype("float64")
    np.testing.assert_array_equal(batch.channels[1][0], scope.samples[0, 1])
    assert batch.metadata["averaging_count_requested"] == 500
    assert validate_averaging_metadata(batch, cfg, require_complete=True) == [500]
    assert batch.metadata["timestamp_basis"] == "host_average_completion"
    assert batch.captured_at_unix_ns.tolist() == [1_000_000_000]
    assert "ACQuire:TYPE AVERage" in scope.commands
    assert "ACQuire:SEGMented:STATe OFF" in scope.commands
    assert "ACQuire:COUNt 500" in scope.commands
    assert [c for c in scope.commands if c.endswith(":DATA?")] == ["CHANnel1:DATA?", "CHANnel2:DATA?"]
    assert not any(c.startswith("ACQuire:HISTory:") and not c.endswith("STATe OFF") for c in scope.commands)
    assert "ACQuire:AVAilable?" not in scope.commands


def test_new_bias_point_clears_previous_accumulation_before_arming():
    device, scope, _manager = source(AveragingScope(), averaged())
    first = device.capture(1, threading.Event())
    scope.samples[0, 1] = np.full(1000, 17., dtype=np.float64)
    second = device.capture(1, threading.Event())
    assert not np.array_equal(first.channels[1], second.channels[1])
    assert second.metadata["averaging_counts_confirmed"] == [500]
    assert scope.commands.count("DISPlay:CLR") == scope.commands.count("SINGle;*OPC") == 2
    for armed in (i for i, command in enumerate(scope.commands) if command == "SINGle;*OPC"):
        assert "DISPlay:CLR" in scope.commands[armed - 7:armed]
        assert "ACQuire:AVERage?" in scope.commands[armed - 7:armed]


@pytest.mark.parametrize("command,reply", [
    ("ACQuire:TYPE?", "SAMP"), ("ACQuire:COUNt?", "1"),
    ("ACQuire:SEGMented:STATe?", "1"), ("ACQuire:SEGMented:MAX?", "1"),
])
def test_rejected_average_configuration_never_arms(command, reply):
    device, scope, _manager = source(AveragingScope(), averaged())
    query = scope.query
    scope.query = lambda value: reply if value == command else query(value)
    with pytest.raises(WaveformCaptureError, match="did not accept averaged acquisition") as error:
        device.capture(1, threading.Event())
    assert error.value.partial.count == 0
    assert "SINGle;*OPC" not in scope.commands


def test_uncleared_average_is_not_reused_for_next_bias():
    device, scope, _manager = source(AveragingScope(), averaged())
    scope.query = partial(lambda original, command: "93" if command == "ACQuire:AVERage?" else original(command), scope.query)
    with pytest.raises(WaveformCaptureError, match="did not clear") as error:
        device.capture(1, threading.Event())
    assert error.value.partial.count == 0
    assert "SINGle;*OPC" not in scope.commands


@pytest.mark.parametrize("confirmed", [0, 42])
def test_incomplete_average_is_failed_with_only_confirmed_contributors_saved(confirmed):
    device, scope, _manager = source(AveragingScope(confirmed=confirmed), averaged())
    with pytest.raises(WaveformCaptureError, match=f"contains {confirmed} of 500") as error:
        device.capture(1, threading.Event())
    batch = error.value.partial
    assert batch.count == int(confirmed > 0)
    assert batch.metadata["averaging_counts_confirmed"] == ([confirmed] if confirmed else [])
    assert len([c for c in scope.commands if c.endswith(":DATA?")]) == (2 if confirmed else 0)


@pytest.mark.parametrize("confirmed", [0, 42])
def test_timeout_preserves_partial_average_with_actual_count(confirmed):
    ticks = iter((0., 2.))
    device, scope, _manager = source(AveragingScope(confirmed=confirmed), averaged(timeout_seconds=1),
                                    clock=lambda: next(ticks))
    with pytest.raises(WaveformCaptureError, match="timed out") as error:
        device.capture(1, threading.Event())
    assert error.value.partial.count == int(confirmed > 0)
    assert error.value.partial.metadata["averaging_counts_confirmed"] == ([confirmed] if confirmed else [])
    armed = scope.commands.index("SINGle;*OPC")
    assert scope.commands.index("STOP", armed) < scope.commands.index("ACQuire:AVERage?", armed)


@pytest.mark.parametrize("confirmed", [0, 42])
def test_cancellation_stops_and_preserves_confirmed_partial_average(confirmed):
    cancelled = threading.Event()
    device, scope, _manager = source(AveragingScope(confirmed=confirmed, esr=(0, 0)), averaged())
    calls = []
    def cancel_during_wait():
        calls.append(True)
        if len(calls) == 2:
            cancelled.set()
    scope.on_esr = cancel_during_wait
    batch = device.capture(1, cancelled)
    assert batch.metadata["cancelled"]
    assert batch.count == int(confirmed > 0)
    assert batch.metadata["averaging_counts_confirmed"] == ([confirmed] if confirmed else [])


@pytest.mark.parametrize("confirmed", [-1, 501, "unavailable", "3.5"])
def test_unconfirmed_average_count_never_downloads_a_waveform(confirmed):
    device, scope, _manager = source(AveragingScope(confirmed=confirmed), averaged())
    with pytest.raises(WaveformCaptureError) as error:
        device.capture(1, threading.Event())
    assert error.value.partial.count == 0
    assert error.value.partial.metadata["averaging_counts_confirmed"] == []
    assert not any(c.endswith(":DATA?") for c in scope.commands)


def test_partial_channel_download_does_not_invent_a_complete_average():
    device, scope, _manager = source(AveragingScope(), averaged())
    scope.samples[0, 2] = OSError("transfer interrupted")
    with pytest.raises(WaveformCaptureError, match="transfer interrupted") as error:
        device.capture(1, threading.Event())
    assert error.value.partial.count == 0
    assert error.value.partial.metadata["averaging_counts_confirmed"] == []


def test_average_output_count_is_separate_from_contributing_count():
    device, scope, _manager = source(AveragingScope(), averaged())
    with pytest.raises(ValueError, match="count=1"):
        device.capture(500, threading.Event())
    assert "SINGle;*OPC" not in scope.commands
    with pytest.raises(ValueError, match="instrument limit"):
        MxoWaveformSource(averaged(averaging_count=16777216), resource_name="TCPIP::mxo::INSTR")


def test_single_contributor_still_uses_explicit_average_mode():
    cfg = averaged(averaging_count=1)
    device, scope, _manager = source(AveragingScope(confirmed=1), cfg)
    batch = device.capture(1, threading.Event())
    assert validate_averaging_metadata(batch, cfg, require_complete=True) == [1]
    assert "ACQuire:TYPE AVERage" in scope.commands


@pytest.mark.parametrize("confirmed,state", [(500, "completed"), (37, "failed")])
def test_service_saves_confirmed_average_and_partial_average(tmp_path, monkeypatch, confirmed, state):
    from euv_acquisition.sources import mxo
    from euv_acquisition.waveform_service import build_server
    from euv_acquisition.waveform_store import read_waveforms

    scope = AveragingScope(confirmed=confirmed)
    manager = Manager(scope)
    monkeypatch.setattr(mxo, "MxoWaveformSource", partial(MxoWaveformSource, resource_manager_factory=lambda: manager))
    server = build_server(backend="mxo", spool=tmp_path, source_id="scope", visa_resource="TCPIP::mxo::INSTR")
    identity = uuid4()
    try:
        server._waveforms.start(identity, averaged().to_dict(), 1)
        server._waveforms._thread.join(5)
        status = server._waveforms.status(identity)
        assert status["state"] == state, status
        manifest, path = server._waveforms.artifact(identity)
        batch = read_waveforms(path, manifest=manifest)
        assert batch.count == 1
        assert batch.metadata["configuration"]["averaging_count"] == 500
        assert batch.metadata["waveform_mode"] == "average"
        assert batch.metadata["averaging_counts_confirmed"] == [confirmed]
        assert batch.channels[1].dtype == np.dtype("float64")
        assert scope.closed and manager.closed
    finally:
        server.close()
