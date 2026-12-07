"""Exercise the real PyVISA binary reader over an in-memory VISA transport."""
from contextlib import nullcontext
from types import SimpleNamespace

import numpy as np
import pytest

pyvisa = pytest.importorskip("pyvisa")
from pyvisa import constants
from pyvisa.resources import MessageBasedResource

from euv_acquisition.sources.mxo import MxoWaveformSource
from euv_acquisition.waveforms import WaveformCaptureConfig


class MemoryVisa:
    """Model VISA term-character and end-of-message read completion."""
    library_path = "in-memory"

    def __init__(self, values, *, fail_read=None):
        payload = values.astype("<f8").tobytes()
        size = str(len(payload)).encode("ascii")
        self.block = b"#" + str(len(size)).encode("ascii") + size + payload + b"\n"
        self.pending = b""
        self.attributes = {}
        self.reads = []
        self.commands = []
        self.binary = False
        self.fail_read = fail_read

    def set_attribute(self, _session, attribute, value):
        self.attributes[attribute] = value
        return constants.StatusCode.success

    def ignore_warning(self, *_args):
        return nullcontext()

    def write(self, _session, message):
        # A successful download must consume its final LF before another query.
        assert not self.pending, "Previous response was not fully consumed"
        self.commands.append(message)
        self.binary = message == b"CHANnel1:DATA?\n"
        if self.binary:
            self.pending = self.block
        else:
            assert message == b"*OPC?\n"
            self.pending = b"1\n"
        return len(message), constants.StatusCode.success

    def read(self, _session, count):
        enabled = bool(self.attributes.get(constants.ResourceAttribute.termchar_enabled, False))
        self.reads.append((self.binary, enabled, count))
        if len(self.reads) == self.fail_read:
            raise pyvisa.errors.VisaIOError(constants.StatusCode.error_input_protocol_violation)
        if not self.pending:
            raise pyvisa.errors.VisaIOError(constants.StatusCode.error_timeout)
        chunk = self.pending[:count]
        status = (constants.StatusCode.success if len(chunk) == len(self.pending)
                  else constants.StatusCode.success_max_count_read)
        if enabled:
            termchar = bytes([self.attributes[constants.ResourceAttribute.termchar]])
            ending = chunk.find(termchar)
            if ending >= 0:
                chunk = chunk[:ending + 1]
                status = constants.StatusCode.success_termination_character_read
        self.pending = self.pending[len(chunk):]
        return chunk, status


@pytest.fixture
def binary_source():
    resources = []

    def create(values, *, fail_read=None):
        transport = MemoryVisa(values, fail_read=fail_read)
        manager = SimpleNamespace(visalib=transport, session=0)
        scope = MessageBasedResource(manager, "USB0::0x0AAD::0x0197::test::INSTR")
        scope.session = 1
        scope.write_termination = "\n"
        scope.read_termination = "\n"
        resources.append(scope)
        config = WaveformCaptureConfig(channels=(1,), sample_rate_hz=1e8, window_seconds=10e-6,
                                       pretrigger_seconds=1e-6, trigger_channel=4, trigger_level_volts=1.)
        device = MxoWaveformSource(config, resource_name="USB0::0x0AAD::0x0197::test::INSTR")
        device._scope = scope
        device._identity = "Rohde&Schwarz,MXO44,test,2.9.2.2"
        return device, scope, transport

    yield create
    for scope in resources:
        scope.session = None


@pytest.mark.parametrize("sample_count", [2000, 131071, 150000])
def test_real_pyvisa_reader_preserves_embedded_newlines_and_consumes_complete_block(binary_source, sample_count):
    # These finite REAL64 values contain both CR and LF in their sample bytes.
    # They must stay data even when a binary response spans multiple VISA reads.
    pattern = np.array([0x3FF0000000000A0D, 0xBFF00D0A00000000], dtype="<u8").view("<f8")
    values = np.resize(pattern, sample_count)
    assert b"\n" in values.tobytes() and b"\r" in values.tobytes()
    device, scope, transport = binary_source(values)

    actual = device._read_waveform(1)

    np.testing.assert_array_equal(actual, values)
    assert actual.dtype == np.dtype("float64")
    assert not transport.pending
    assert scope.read_termination == "\n"
    binary_reads = [entry for entry in transport.reads if entry[0]]
    assert binary_reads and all(not term_enabled for _binary, term_enabled, _count in binary_reads)
    if len(transport.block) > 1024 * 1024:
        assert len(binary_reads) > 1
    assert scope.query("*OPC?") == "1"
    assert transport.reads[-1][1]  # ASCII reads have their termination restored.
    assert not transport.pending


@pytest.mark.parametrize("fail_read", [1, 2])
def test_binary_transport_failure_restores_text_termination_and_identifies_query(binary_source, fail_read):
    values = np.arange(150000, dtype=np.float64)
    device, scope, transport = binary_source(values, fail_read=fail_read)

    with pytest.raises(RuntimeError, match="CHANnel1:DATA") as error:
        device._read_waveform(1)

    assert "VI_ERROR_INP_PROT_VIOL" in str(error.value)
    assert "2.9.2.2" in str(error.value)
    assert scope.read_termination == "\n"
    assert transport.attributes[constants.ResourceAttribute.termchar_enabled]
    assert all(not term_enabled for _binary, term_enabled, _count in transport.reads)
    assert transport.commands == [b"CHANnel1:DATA?\n"]
