import threading

import numpy as np
import pytest

from euv_acquisition.sources.mxo import MxoWaveformSource
from euv_acquisition.waveforms import WaveformCaptureConfig, WaveformCaptureError


def config(**changes):
    values = dict(channels=(1, 2), sample_rate_hz=100_000_000.0, window_seconds=10e-6,
                  pretrigger_seconds=1e-6, trigger_channel=4, trigger_level_volts=1.0)
    return WaveformCaptureConfig(**(values | changes))


class FakeScope:
    def __init__(self, *, count=3, esr=(0, 1)):
        self.commands = []
        self.esr = iter(esr)
        self.count = count
        self.index = 0
        self.identity = "Rohde&Schwarz,MXO44,123456,2.11"
        self.unit = "V"
        self.rate = "100000000"
        self.points = "1000"
        self.error = '0,"No error"'
        self.headers = {}
        self.samples = {}
        self.on_esr = None
        self.closed = False

    def write(self, command):
        self.commands.append(command)
        if command.startswith("ACQuire:HISTory:CURRent "):
            self.index = int(command.rsplit(" ", 1)[1])

    def query(self, command):
        self.commands.append(command)
        if command == "*IDN?":
            return self.identity
        if command == "*OPC?":
            return "1"
        if command == "SYSTem:ERRor?":
            return self.error
        if command == "ACQuire:SRReal?":
            return self.rate
        if command == "ACQuire:POINts?":
            return self.points
        if command == "*ESR?":
            if self.on_esr:
                self.on_esr()
            return str(next(self.esr, 1))
        if command == "ACQuire:AVAilable?":
            return str(self.count)
        if command == "ACQuire:HISTory:TSRelative?":
            return str(self.index * 0.01)
        if command == "ACQuire:HISTory:ISODate?":
            return f'"2026-12-06T21:00:00.{30 + self.index:02d}0000000"'
        if command.startswith("PROBe"):
            if command.endswith("ATTenuation:MODE?"):
                return "AUTO"
            if command.endswith("ATTenuation:AUTO?") or command.endswith("ATTenuation:MANual?"):
                return "50"
            if command.endswith("UNIT?"):
                return self.unit
        if command.startswith("CHANnel"):
            channel = int(command[7])
            if command.endswith("DATA:HEADer?"):
                return self.headers.get((self.index, channel), "-1e-6,8.99e-6,1000,1")
            for suffix, value in (("UDUNit?", "0"), ("EATTenuation?", "1"),
                                  ("EATScale?", "LIN"), ("SCALe?", "0.1"),
                                  ("OFFSet?", "0"), ("INVert?", "0"), ("COUPling?", "DC")):
                if command.endswith(suffix):
                    return value
        raise AssertionError(f"Unexpected query {command}")

    def query_binary_values(self, command, **options):
        self.commands.append(command)
        assert options == dict(datatype="d", is_big_endian=False, container=np.array)
        channel = int(command[7])
        values = self.samples.get((self.index, channel),
                                  np.arange(1000, dtype=np.float64) / 1000 + channel + self.index)
        if isinstance(values, Exception):
            raise values
        return values

    def close(self):
        self.closed = True


class Manager:
    def __init__(self, scope):
        self.scope = scope
        self.closed = False

    def open_resource(self, resource_name):
        assert resource_name == "TCPIP::mxo::INSTR"
        return self.scope

    def close(self):
        self.closed = True


def source(scope=None, capture_config=None, **options):
    scope = scope or FakeScope()
    manager = Manager(scope)
    device = MxoWaveformSource(capture_config or config(), resource_name="TCPIP::mxo::INSTR",
                               resource_manager_factory=lambda: manager,
                               unix_time_ns=lambda: 1_000_000_000, **options)
    device.open()
    return device, scope, manager


def test_segmented_channels_preserve_all_voltages_and_timing_without_probe_rescaling():
    device, scope, _manager = source()
    captured = device.capture(3, threading.Event())

    assert captured.count == 3
    assert set(captured.channels) == {1, 2}
    assert captured.channels[1].shape == (3, 1000)
    assert captured.channels[1].dtype == np.dtype("float64")
    np.testing.assert_array_equal(captured.channels[2][0], np.arange(1000) / 1000 + 2 - 2)
    np.testing.assert_array_equal(captured.captured_at_unix_ns, [980_000_000, 990_000_000, 1_000_000_000])
    assert captured.time_seconds[0] == -1e-6
    assert captured.time_seconds[-1] == 8.99e-6
    assert captured.metadata["channel_settings"]["1"]["probe_attenuation"] == 50
    assert captured.metadata["probe_scaling_applied"]
    assert captured.metadata["voltage_reference"] == "probe_tip"
    assert captured.metadata["visa_resource"] == "TCPIP::mxo::INSTR"
    assert len(captured.metadata["instrument_iso_dates"]) == 3
    assert "ACQuire:TYPE SAMPle" in scope.commands
    assert "ACQuire:SEGMented:MAX OFF" in scope.commands
    assert "ACQuire:COUNt 3" in scope.commands
    assert "SINGle;*OPC" in scope.commands
    assert "TRIGger:EVENt1:SOURce C4" in scope.commands
    assert "EXPort:WAVeform:SCOPe ALL" in scope.commands
    assert [command for command in scope.commands if command.startswith("ACQuire:HISTory:CURRent ")] == [
        "ACQuire:HISTory:CURRent -2", "ACQuire:HISTory:CURRent -1", "ACQuire:HISTory:CURRent 0"]


def test_cancel_before_arm_does_not_start_scope():
    device, scope, _manager = source()
    cancelled = threading.Event()
    cancelled.set()
    captured = device.capture(3, cancelled)
    assert captured.count == 0
    assert captured.metadata["cancelled"]
    assert "SINGle;*OPC" not in scope.commands


def test_cancel_waiting_for_triggers_stops_then_drains_acquired_history():
    device, scope, _manager = source(FakeScope(count=2, esr=(0, 0)))
    cancelled = threading.Event()
    calls = []

    def on_query():
        calls.append(True)
        if len(calls) == 2:
            cancelled.set()

    scope.on_esr = on_query
    captured = device.capture(3, cancelled)
    assert captured.count == 2
    assert captured.metadata["cancelled"]
    armed = scope.commands.index("SINGle;*OPC")
    assert scope.commands.index("STOP", armed) < scope.commands.index("ACQuire:AVAilable?", armed)


def test_timeout_preserves_acquired_waveforms_in_error():
    ticks = iter((0.0, 2.0))
    device, _scope, _manager = source(FakeScope(count=1), config(timeout_seconds=1), clock=lambda: next(ticks))
    with pytest.raises(WaveformCaptureError, match="timed out") as result:
        device.capture(3, threading.Event())
    assert result.value.partial.count == 1
    assert not result.value.partial.metadata["cancelled"]


def test_insufficient_memory_is_explicit_with_partial_waveforms():
    device, _scope, _manager = source(FakeScope(count=2))
    with pytest.raises(WaveformCaptureError, match="retained 2 of 3") as result:
        device.capture(3, threading.Event())
    assert result.value.partial.count == 2


def test_transfer_failure_retains_previous_complete_multichannel_shots():
    device, scope, _manager = source()
    scope.samples[(-1, 2)] = OSError("connection interrupted")
    with pytest.raises(WaveformCaptureError, match="connection interrupted") as result:
        device.capture(3, threading.Event())
    assert result.value.partial.count == 1
    assert all(values.shape == (1, 1000) for values in result.value.partial.channels.values())


def test_changed_channel_axis_cannot_be_treated_as_simultaneous():
    device, scope, _manager = source()
    scope.headers[(-1, 2)] = "0,9.99e-6,1000,1"
    with pytest.raises(WaveformCaptureError, match="axes changed") as result:
        device.capture(3, threading.Event())
    assert result.value.partial.count == 1


@pytest.mark.parametrize("header", ["0,1,1000,2", "0,0,1000,1", "nan,1,1000,1", "0,1,1,1", "0,1,1000"])
def test_invalid_headers_rejected(header):
    with pytest.raises(ValueError):
        MxoWaveformSource._time_axis(header)


def test_external_trigger_uses_analog_edge_commands():
    device, scope, _manager = source(capture_config=config(trigger_channel="external", trigger_slope="negative"))
    assert "TRIGger:EVENt1:TYPE ANEDge" in scope.commands
    assert "TRIGger:EVENt1:SOURce EXTernanalog" in scope.commands
    assert "TRIGger:ANEDge:LEVel 1" in scope.commands
    assert "TRIGger:EVENt1:EDGE:SLOPe negative" in scope.commands
    device.close()


@pytest.mark.parametrize("attribute,value,match", [
    ("identity", "Other,Instrument,1,1", "Expected an MXO"),
    ("unit", "A", "requires volts"),
    ("rate", "50000000", "actual sample rate"),
    ("points", "2000", "record length"),
    ("error", '-222,"Data out of range"', "rejected configuration"),
])
def test_open_failure_is_explicit_and_closes_transport(attribute, value, match):
    scope = FakeScope()
    setattr(scope, attribute, value)
    manager = Manager(scope)
    device = MxoWaveformSource(config(), resource_name="TCPIP::mxo::INSTR", resource_manager_factory=lambda: manager)
    with pytest.raises(ValueError if attribute != "error" else RuntimeError, match=match):
        device.open()
    assert scope.closed and manager.closed


def test_close_stops_scope_and_releases_both_transports():
    device, scope, manager = source()
    device.close()
    assert scope.commands[-2:] == ["STOP", "*OPC?"]
    assert scope.closed and manager.closed
    device.close()


@pytest.mark.parametrize("count", [0, -1, True, 1.5, 16777216])
def test_invalid_count_never_arms_scope(count):
    device, scope, _manager = source()
    with pytest.raises(ValueError):
        device.capture(count, threading.Event())
    assert "SINGle;*OPC" not in scope.commands


def test_probe_settings_are_refreshed_for_each_bias_capture():
    device, scope, _manager = source()
    before = scope.commands.count("PROBe1:SETup:ATTenuation:MODE?")
    device.capture(3, threading.Event())
    assert scope.commands.count("PROBe1:SETup:ATTenuation:MODE?") == before + 1
