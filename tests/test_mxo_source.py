import threading
from collections import deque
from functools import partial
from types import SimpleNamespace
from uuid import uuid4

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
        self.errors = deque()
        self.failures = {}
        self.acquisition_count = 0
        self.acquisition_mode = "SAMP"
        self.segmented = True
        self.maximize = False
        self.user_unit = False
        self.override_unit = "V"
        self.headers = {}
        self.samples = {}
        self.on_esr = None
        self.closed = False

    def write(self, command):
        self.commands.append(command)
        if command.startswith("ACQuire:HISTory:CURRent "):
            self.index = int(command.rsplit(" ", 1)[1])
        if command.startswith("ACQuire:COUNt "):
            self.acquisition_count = int(command.rsplit(" ", 1)[1])
        if command.startswith("ACQuire:TYPE "):
            self.acquisition_mode = command.rsplit(" ", 1)[1].upper()
        if command.startswith("ACQuire:SEGMented:STATe "):
            self.segmented = command.endswith("ON")

    def query(self, command):
        assert self.read_termination == "\n"
        self.commands.append(command)
        if command in self.failures:
            raise self.failures[command]
        if command == "*IDN?":
            return self.identity
        if command == "*OPC?":
            return "1"
        if command == "SYSTem:ERRor?":
            return self.errors.popleft() if self.errors else '0,"No error"'
        if command == "ACQuire:COUNt?":
            return str(self.acquisition_count)
        if command == "ACQuire:TYPE?":
            return self.acquisition_mode
        if command == "ACQuire:SEGMented:STATe?":
            return str(int(self.segmented))
        if command == "ACQuire:SEGMented:MAX?":
            return str(int(self.maximize))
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
            if command.endswith("ADVanced:UNIT?"):
                return self.override_unit
            if command.endswith("ATTenuation:UNIT?"):
                return self.unit
        if command.startswith("CHANnel"):
            channel = int(command[7])
            if command.endswith("DATA:HEADer?"):
                return self.headers.get((self.index, channel), "-1e-6,8.99e-6,1000,1")
            for suffix, value in (("UDUNit?", str(int(self.user_unit))), ("EATTenuation?", "1"),
                                  ("EATScale?", "LIN"), ("SCALe?", "0.1"),
                                  ("OFFSet?", "0"), ("INVert?", "0"), ("COUPling?", "DC")):
                if command.endswith(suffix):
                    return value
        raise AssertionError(f"Unexpected query {command}")

    def query_binary_values(self, command, **options):
        self.commands.append(command)
        assert self.read_termination is None
        assert options == dict(datatype="d", is_big_endian=False, container=np.array, chunk_size=1024 * 1024)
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
    assert scope.read_termination == "\n"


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
])
def test_open_failure_is_explicit_and_closes_transport(attribute, value, match):
    scope = FakeScope()
    setattr(scope, attribute, value)
    manager = Manager(scope)
    device = MxoWaveformSource(config(), resource_name="TCPIP::mxo::INSTR", resource_manager_factory=lambda: manager)
    with pytest.raises(ValueError, match=match):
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


@pytest.mark.parametrize("firmware", ["2.6", "2.9.2.2", "2.10.2.86"])
def test_legacy_firmware_captures_all_50_segments_without_new_unit_queries(firmware, caplog):
    scope = FakeScope(count=50)
    scope.identity = f"Rohde&Schwarz,MXO44,123456,{firmware}"
    for channel in (1, 2):
        scope.failures[f"CHANnel{channel}:UDUNit?"] = TimeoutError("Unsupported query")
        scope.failures[f"PROBe{channel}:SETup:ADVanced:UNIT?"] = TimeoutError("Unsupported query")
    with caplog.at_level("INFO", logger="euv_acquisition.sources.mxo"):
        device, scope, _manager = source(scope)
        captured = device.capture(50, threading.Event())
    assert captured.count == 50
    assert captured.metadata["firmware"] == firmware
    assert captured.metadata["configured_count"] == captured.metadata["available_count"] == 50
    assert captured.metadata["segmented"]
    assert captured.channels[1].shape == captured.channels[2].shape == (50, 1000)
    for channel in (1, 2):
        for index, values in enumerate(captured.channels[channel]):
            np.testing.assert_array_equal(values, np.arange(1000) / 1000 + channel + (index - 49))
        assert not captured.metadata["channel_settings"][str(channel)]["user_unit_override_supported"]
        assert f"CHANnel{channel}:UDUNit?" not in scope.commands
        assert f"PROBe{channel}:SETup:ATTenuation:UNIT?" in scope.commands
    assert "arming 50 segmented acquisitions" in caplog.text
    assert "retained 50 of 50" in caplog.text


def test_legacy_firmware_still_requires_voltage_probe_units():
    scope = FakeScope()
    scope.identity = "Rohde&Schwarz,MXO44,123456,2.9.2.2"
    scope.unit = "A"
    with pytest.raises(ValueError, match="requires volts"):
        source(scope)
    assert scope.closed


@pytest.mark.parametrize("unit", ["V", "A", "W"])
def test_modern_firmware_checks_actual_override_units(unit):
    scope = FakeScope()
    scope.user_unit = True
    scope.override_unit = unit
    if unit != "V":
        with pytest.raises(ValueError, match="requires volts"):
            source(scope)
        assert scope.closed
    else:
        device, scope, _manager = source(scope)
        captured = device.capture(3, threading.Event())
        assert captured.metadata["channel_settings"]["1"]["user_unit_override"]
        assert captured.metadata["channel_settings"]["1"]["units"] == "V"
    assert "PROBe1:SETup:ADVanced:UNIT?" in scope.commands


@pytest.mark.parametrize("identity", ["Rohde&Schwarz,MXO44,123456", "Rohde&Schwarz,MXO44,123456,unknown"])
def test_unknown_firmware_fails_explicitly_before_configuration(identity):
    scope = FakeScope()
    scope.identity = identity
    with pytest.raises(ValueError, match="firmware capabilities"):
        source(scope)
    assert scope.closed
    assert scope.commands == ["*IDN?"]


def test_query_timeout_identifies_command_instrument_and_firmware():
    scope = FakeScope()
    scope.failures["PROBe1:SETup:ATTenuation:UNIT?"] = TimeoutError("VI_ERROR_TMO")
    with pytest.raises(RuntimeError, match="PROBe1:SETup:ATTenuation:UNIT") as error:
        source(scope)
    assert scope.identity in str(error.value)
    assert "VI_ERROR_TMO" in str(error.value)
    assert scope.closed


def test_prior_errors_are_reported_separately_from_new_configuration_errors(caplog):
    scope = FakeScope()
    old_error = '-113,"Undefined header;CHANnel2:UDUNit?"'
    scope.errors.append(old_error)
    with caplog.at_level("WARNING", logger="euv_acquisition.sources.mxo"):
        device, scope, _manager = source(scope)
    captured = device.capture(3, threading.Event())
    assert captured.metadata["errors_before_configuration"] == [old_error]
    assert "before configuration" in caplog.text and old_error in caplog.text
    assert scope.commands.index("SYSTem:ERRor?") < scope.commands.index("STOP")


def test_new_configuration_errors_are_not_ignored():
    scope = FakeScope()
    original_write = scope.write

    def write(command):
        original_write(command)
        if command == "ACQuire:TYPE SAMPle":
            scope.errors.append('-222,"Data out of range"')

    scope.write = write
    with pytest.raises(RuntimeError, match="rejected configuration") as error:
        source(scope)
    assert "Data out of range" in str(error.value)
    assert scope.identity in str(error.value)
    assert scope.closed


@pytest.mark.parametrize("errors,match", [
    (["invalid reply"], "Invalid MXO error reply"),
    (['-222,"Data out of range"'] * 40, "error queue did not clear"),
])
def test_invalid_or_unending_error_queue_fails_with_bounded_queries(errors, match):
    scope = FakeScope()
    scope.errors.extend(errors)
    with pytest.raises(RuntimeError, match=match):
        source(scope)
    assert scope.commands.count("SYSTem:ERRor?") <= 32
    assert "STOP" not in scope.commands
    assert scope.closed


@pytest.mark.parametrize("command,reply", [
    ("ACQuire:COUNt?", "1"),
    ("ACQuire:SEGMented:STATe?", "0"),
    ("ACQuire:SEGMented:MAX?", "1"),
])
def test_rejected_segment_configuration_does_not_arm_scope(command, reply):
    device, scope, _manager = source()
    original_query = scope.query

    def query(value):
        return reply if value == command else original_query(value)

    scope.query = query
    with pytest.raises(WaveformCaptureError, match="did not accept finite segmented acquisition") as error:
        device.capture(50, threading.Event())
    assert error.value.partial.count == 0
    assert "SINGle;*OPC" not in scope.commands


def test_service_forwards_scope_diagnostics_and_persists_all_50_waveforms(tmp_path, monkeypatch):
    from euv_acquisition.sources import mxo
    from euv_acquisition.waveform_service import build_server
    from euv_acquisition.waveform_store import read_waveforms

    scope = FakeScope(count=50)
    scope.identity = "Rohde&Schwarz,MXO44,123456,2.9.2.2"
    scope.errors.append('-113,"Undefined header;CHANnel2:UDUNit?"')
    manager = Manager(scope)
    monkeypatch.setattr(mxo, "MxoWaveformSource", partial(MxoWaveformSource,
                        resource_manager_factory=lambda: manager, unix_time_ns=lambda: 1_000_000_000))
    records = []
    logger = SimpleNamespace(log=lambda message, **fields: records.append((message, fields)))
    server = build_server(backend="mxo", spool=tmp_path, source_id="scope",
                          visa_resource="TCPIP::mxo::INSTR", logger=logger)
    identity = uuid4()
    try:
        server._waveforms.start(identity, config().to_dict(), 50)
        server._waveforms._thread.join(5)
        status = server._waveforms.status(identity)
        assert status["state"] == "completed", status
        manifest, path = server._waveforms.artifact(identity)
        batch = read_waveforms(path, manifest=manifest)
        assert batch.count == 50 and batch.channels[2].shape == (50, 1000)
        np.testing.assert_array_equal(batch.channels[2][0], np.arange(1000) / 1000 + 2 - 49)
        events = {fields["event"]: fields for _message, fields in records}
        assert events["mxo_opened"]["firmware"] == "2.9.2.2"
        assert events["mxo_prior_errors"]["level"] == "WARNING"
        assert events["mxo_arming"]["configured_count"] == 50
        assert events["mxo_acquired"]["available_count"] == 50
        assert events["waveform_capture_finished"]["captured"] == 50
        assert scope.closed and manager.closed
    finally:
        server.close()


def test_logging_failure_does_not_interrupt_capture_or_cleanup():
    def failed_log(*_args, **_kwargs):
        raise OSError("Logger disconnected")

    device, scope, manager = source(log=failed_log)
    assert device.capture(3, threading.Event()).count == 3
    device.close()
    assert scope.closed and manager.closed
