import struct
import threading

import numpy as np
import pytest

from euv_acquisition.sources.siglent_waveforms import SiglentWaveformSource
from euv_acquisition.waveforms import WaveformCaptureConfig, WaveformCaptureError


def config(**changes):
    values = dict(channels=(1, 2), sample_rate_hz=1_000_000.0, window_seconds=.001,
                  pretrigger_seconds=.0002, trigger_channel=4, trigger_level_volts=1.0)
    return WaveformCaptureConfig(**(values | changes))


def descriptor(channel, start, frames, total, *, points=1000, interval_points=1, order=0):
    value = bytearray(346 + frames * 16)
    value[:8] = b"WAVEDESC"
    for offset, fmt, field in [(0x20, "H", 1), (0x22, "H", order), (0x24, "I", 346),
                               (0x74, "I", points), (0x88, "I", interval_points),
                               (0x90, "I", frames), (0x94, "I", total),
                               (0x9c, "f", .125), (0xa0, "f", .25), (0xa4, "f", 8192),
                               (0xac, "H", 16), (0xb0, "f", 1e-6), (0xb4, "d", .0003),
                               (0x148, "f", 50), (0x158, "H", channel - 1)]:
        struct.pack_into("<" + fmt, value, offset, field)
    for frame in range(frames):
        offset = 346 + frame * 16
        struct.pack_into("<d", value, offset, 1 + (start + frame) * .01)
        value[offset + 8:offset + 12] = bytes([0, 21, 6, 12])
        struct.pack_into("<h", value, offset + 12, 2026)
    return bytes(value)


def block(payload):
    size = str(len(payload)).encode()
    return b"#" + str(len(size)).encode() + size + payload + b"\n\n"


class Scope:
    def __init__(self, *, count=3, chunk_frames=2, trigger_states=("STOP",)):
        self.count, self.chunk_frames = count, chunk_frames
        self.trigger_states = iter(trigger_states)
        self.commands = []
        self.channel, self.offset = 1, 0
        self.closed = False
        self.identity = "Siglent Technologies,SDS2354X HD,SERIAL,1.0"
        self.unit, self.rate, self.timebase, self.acquisition_type = "V", "1000000", ".0001", "NORMal"
        self.request_count = None
        self.accepted_count = None
        self.on_status = None
        self.preamble_changes = {}
        self.data_failures = set()

    def write(self, command):
        self.commands.append(command)
        if command.startswith(":WAVeform:SOURce C"):
            self.channel = int(command[-1])
        if command.startswith(":WAVeform:SEQuence 0,"):
            self.offset = int(command.rsplit(",", 1)[1]) - 1
        if command.startswith(":ACQuire:SEQuence:COUNt "):
            self.request_count = int(command.rsplit(" ", 1)[1])

    def query(self, command):
        self.commands.append(command)
        if command == "*IDN?":
            return self.identity
        if command == "*OPC?":
            return "1"
        if command == ":ACQuire:SRATe?":
            return self.rate
        if command == ":TIMebase:SCALe?":
            return self.timebase
        if command == ":ACQuire:TYPE?":
            return self.acquisition_type
        if command.startswith(":CHANnel") and command.endswith(":UNIT?"):
            return self.unit
        if command == ":ACQuire:SEQuence:COUNt?":
            return str(self.request_count if self.accepted_count is None else self.accepted_count)
        if command == ":TRIGger:STATus?":
            if self.on_status:
                self.on_status()
            return next(self.trigger_states, "STOP")
        raise AssertionError(command)

    def read_raw(self):
        command = self.commands[-1]
        frames = min(self.chunk_frames, self.count - self.offset)
        if command == ":WAVeform:PREamble?":
            result = bytearray(descriptor(self.channel, self.offset, frames, self.count))
            change = self.preamble_changes.get((self.offset, self.channel))
            if change:
                change(result)
            return block(result)
        if command == ":WAVeform:DATA?":
            if (self.offset, self.channel) in self.data_failures:
                raise OSError("read failed")
            codes = np.arange(frames * 1000).reshape(frames, 1000) + self.channel * 100 + self.offset * 1000
            return block(codes.astype("<i2").tobytes())
        raise AssertionError(command)

    def close(self):
        self.closed = True


class Manager:
    def __init__(self, scope):
        self.scope, self.closed = scope, False

    def open_resource(self, name):
        assert name == "TCPIP::siglent::INSTR"
        return self.scope

    def close(self):
        self.closed = True


def source(scope=None, capture_config=None, **options):
    scope = scope or Scope()
    manager = Manager(scope)
    result = SiglentWaveformSource(capture_config or config(), resource_name="TCPIP::siglent::INSTR",
                                   resource_manager_factory=lambda: manager, **options)
    result.open()
    return result, scope, manager


def test_all_channels_and_sequence_chunks_are_saved_at_full_resolution():
    device, scope, _manager = source()
    result = device.capture(3, threading.Event())
    assert result.count == 3
    assert all(samples.shape == (3, 1000) for samples in result.channels.values())
    expected = (np.arange(3000).reshape(3, 1000) + 100) * (.125 * 50 / 8192) - .25 * 50
    np.testing.assert_array_equal(result.channels[1], expected)
    assert result.channels[1].dtype == np.dtype("float64")
    assert result.time_seconds[0] == pytest.approx(-.0002)
    assert result.time_seconds[1] - result.time_seconds[0] == pytest.approx(1e-6)
    assert np.all(np.diff(result.captured_at_unix_ns) == 10_000_000)
    assert result.metadata["probe_scaling_applied"]
    assert result.metadata["voltage_reference"] == "probe_tip"
    assert result.metadata["visa_resource"] == "TCPIP::siglent::INSTR"
    assert len(result.metadata["preambles"]) == 2
    assert result.metadata["preambles"][0]["1"]["probe_attenuation"] == 50
    assert ":WAVeform:INTerval 1" in scope.commands
    assert ":WAVeform:POINt 0" in scope.commands
    assert ":WAVeform:WIDTh WORD" in scope.commands
    assert ":WAVeform:SEQuence 0,3" in scope.commands
    assert ":TRIGger:EDGE:SOURce C4" in scope.commands


def test_full_signed_container_preserves_low_bits_and_negative_values():
    driver, _scope, _manager = source()
    preamble = descriptor(1, 0, 1, 1)
    codes = np.zeros(1000, dtype="<i2")
    codes[:6] = [-32768, -1, 0, 1, 15, 32767]
    _times, volts, _stamps, _meta = driver._decode(preamble, codes.tobytes(), .0001)
    np.testing.assert_array_equal(volts[0, :6], codes[:6].astype(float) * (.125 * 50 / 8192) - 12.5)


def test_cancellation_before_arm_returns_empty_without_starting():
    driver, scope, _manager = source()
    cancel = threading.Event()
    cancel.set()
    result = driver.capture(3, cancel)
    assert result.count == 0
    assert result.metadata["cancelled"]
    assert ":TRIGger:RUN" not in scope.commands


def test_cancellation_stops_and_retains_all_already_acquired_frames():
    driver, scope, _manager = source(Scope(count=2, trigger_states=("READY",)))
    cancel = threading.Event()
    scope.on_status = cancel.set
    result = driver.capture(3, cancel)
    assert result.count == 2
    assert result.metadata["cancelled"]
    assert scope.commands.index(":STOP", scope.commands.index(":TRIGger:RUN")) < scope.commands.index(":WAVeform:PREamble?")


def test_timeout_retains_partial_frames_in_error():
    ticks = iter([0, 2])
    driver, _scope, _manager = source(Scope(count=1), config(timeout_seconds=1), clock=lambda: next(ticks))
    with pytest.raises(WaveformCaptureError, match="timed out") as result:
        driver.capture(3, threading.Event())
    assert result.value.partial.count == 1


def test_transfer_failure_retains_only_complete_multichannel_chunks():
    driver, scope, _manager = source()
    scope.data_failures.add((2, 2))
    with pytest.raises(WaveformCaptureError, match="read failed") as result:
        driver.capture(3, threading.Event())
    assert result.value.partial.count == 2
    assert set(result.value.partial.channels) == {1, 2}


def test_truncated_acquisition_is_not_success():
    driver, _scope, _manager = source(Scope(count=2))
    with pytest.raises(WaveformCaptureError, match="captured 2 of 3") as result:
        driver.capture(3, threading.Event())
    assert result.value.partial.count == 2


def test_count_not_accepted_by_scope_never_arms():
    driver, scope, _manager = source()
    scope.accepted_count = 2
    with pytest.raises(WaveformCaptureError, match="accepted 2 segments"):
        driver.capture(3, threading.Event())
    assert ":TRIGger:RUN" not in scope.commands


@pytest.mark.parametrize("offset,fmt,value,match", [
    (0x88, "I", 10, "decimated"), (0x84, "I", 3, "cropped"),
    (0x20, "H", 0, "WORD"), (0x158, "H", 3, "wrong waveform"),
    (0xa4, "f", 0, "scaling"), (0xb0, "f", float("nan"), "not finite"),
])
def test_invalid_preamble_cannot_be_accepted(offset, fmt, value, match):
    driver, scope, _manager = source()
    scope.preamble_changes[(0, 1)] = lambda data: struct.pack_into("<" + fmt, data, offset, value)
    with pytest.raises(WaveformCaptureError, match=match):
        driver.capture(3, threading.Event())


def test_channel_timestamp_mismatch_is_rejected():
    driver, scope, _manager = source()
    scope.preamble_changes[(0, 2)] = lambda data: struct.pack_into("<d", data, 346, 1.005)
    with pytest.raises(WaveformCaptureError, match="timestamps do not match") as result:
        driver.capture(3, threading.Event())
    assert result.value.partial.count == 0


@pytest.mark.parametrize("attribute,value,match", [
    ("identity", "Other,Instrument,1,1", "Expected a Siglent"),
    ("rate", "500000", "sample rate"), ("timebase", ".0002", "capture window"),
    ("unit", "A", "requires volts"), ("acquisition_type", "AVER", "unaveraged"),
])
def test_configuration_rejection_closes_transport(attribute, value, match):
    scope = Scope()
    setattr(scope, attribute, value)
    manager = Manager(scope)
    driver = SiglentWaveformSource(config(), resource_name="TCPIP::siglent::INSTR", resource_manager_factory=lambda: manager)
    with pytest.raises(ValueError, match=match):
        driver.open()
    assert scope.closed and manager.closed


def test_external_trigger_and_arbitrary_pretrigger_are_configured():
    driver, scope, _manager = source(capture_config=config(trigger_channel="external", pretrigger_seconds=.0004, trigger_slope="negative"))
    assert ":TRIGger:EDGE:SOURce EX" in scope.commands
    assert ":TRIGger:EDGE:SLOPe FALLing" in scope.commands
    delay_command = next(command for command in scope.commands if command.startswith(":TIMebase:DELay "))
    assert float(delay_command.rsplit(" ", 1)[1]) == pytest.approx(.0001)
    driver.close()


def test_close_stops_and_releases_transport():
    driver, scope, manager = source()
    driver.close()
    assert scope.commands[-3:] == [":STOP", ":ACQuire:SEQuence OFF", "*OPC?"]
    assert scope.closed and manager.closed
    driver.close()


@pytest.mark.parametrize("response", [b"missing header", b"#0\n", b"#3abc", b"#210a", b"#11aa"])
def test_malformed_binary_blocks_are_rejected(response):
    driver, scope, _manager = source()
    scope.read_raw = lambda: response
    with pytest.raises(ValueError):
        driver._read_block(":WAVeform:DATA?")


def test_existing_siglent_service_offers_finite_capture_without_opening_visa(tmp_path):
    from euv_acquisition.siglent_service import _build_server, _parse_args

    args = _parse_args(["--spool", str(tmp_path), "--visa-resource", "TCPIP::siglent::INSTR",
                        "--source-id", "siglent-test"])
    server = _build_server(args)
    assert server._waveforms is not None
    finite_source = server._waveforms._factory(config())
    assert isinstance(finite_source, SiglentWaveformSource)
    assert finite_source._scope is None
    assert finite_source.config.channels == (1, 2)
