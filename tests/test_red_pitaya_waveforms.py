import threading

import numpy as np
import pytest

from euv_acquisition.sources.red_pitaya_waveforms import RedPitayaWaveformSource
from euv_acquisition.waveforms import WaveformCaptureConfig, WaveformCaptureError


class Api:
    RP_OK = 0
    RP_CH_1, RP_CH_2 = 0, 1
    RP_TRIG_SRC_DISABLED, RP_TRIG_SRC_EXT_PE, RP_TRIG_SRC_CHB_NE = 0, 1, 2
    RP_TRIG_STATE_TRIGGERED = 1

    def __init__(self):
        self.calls = []
        self.triggered = True
        self.fail_channel = None

    def __getattr__(self, name):
        def call(*args):
            self.calls.append((name, args))
            if name == "rp_AcqGetTriggerState":
                return 0, int(self.triggered)
            if name == "rp_AcqGetBufferFillState":
                return 0, True
            if name == "rp_AcqGetWritePointerAtTrig":
                return 0, 1
            if name == "rp_AcqGetDataVNP":
                channel, _, target = args
                if channel == self.fail_channel:
                    return 42
                target[:] = np.arange(len(target)) + 100 * channel
            return 0
        return call


def config(**changes):
    return WaveformCaptureConfig(**(dict(channels=(1, 2), sample_rate_hz=125e6,
        window_seconds=8 / 125e6, pretrigger_seconds=2 / 125e6,
        trigger_channel="external", trigger_level_volts=1., timeout_seconds=1.) | changes))


def test_both_channels_are_read_from_same_trigger_pointer_without_averaging():
    api = Api()
    source = RedPitayaWaveformSource(config(), rp_api=api, sleep=lambda _: None)
    source.open()
    batch = source.capture(3, threading.Event())
    source.close()
    assert batch.count == 3
    np.testing.assert_array_equal(batch.channels[1], np.tile(np.arange(8), (3, 1)))
    np.testing.assert_array_equal(batch.channels[2], np.tile(np.arange(8) + 100, (3, 1)))
    assert ("rp_AcqSetAveraging", (False,)) in api.calls
    reads = [args for name, args in api.calls if name == "rp_AcqGetDataVNP"]
    assert len(reads) == 6 and all(args[1] == 16383 for args in reads)
    assert batch.time_seconds[2] == 0
    assert api.calls[-1][0] == "rp_Release"


def test_channel_trigger_and_decimation_are_explicit():
    api = Api()
    source = RedPitayaWaveformSource(config(sample_rate_hz=62.5e6,
        trigger_channel=2, trigger_slope="negative"), rp_api=api, sleep=lambda _: None)
    source.open()
    source.capture(1, threading.Event())
    source.close()
    assert ("rp_AcqSetDecimationFactor", (2,)) in api.calls
    assert ("rp_AcqSetTriggerLevel", (1, 1.)) in api.calls
    assert ("rp_AcqSetTriggerSrc", (api.RP_TRIG_SRC_CHB_NE,)) in api.calls


def test_timeout_carries_complete_previous_shots():
    api = Api()
    clock = iter([0, .1, 2])
    source = RedPitayaWaveformSource(config(), rp_api=api, sleep=lambda _: None,
                                    clock=lambda: next(clock))
    source.open()
    with pytest.raises(WaveformCaptureError, match="Timed out") as captured:
        source.capture(3, threading.Event())
    source.close()
    assert captured.value.partial.count == 1


def test_cancel_before_trigger_returns_empty_batch_and_stops():
    api = Api()
    stop = threading.Event()
    source = RedPitayaWaveformSource(config(), rp_api=api, sleep=lambda _: stop.set())
    source.open()
    batch = source.capture(5, stop)
    source.close()
    assert batch.count == 0 and batch.metadata["cancelled"]
    assert not [x for x in api.calls if x[0] == "rp_AcqGetDataVNP"]


def test_final_stop_failure_preserves_all_already_read_waveforms():
    class StopFailure(Api):
        stops = 0
        def rp_AcqStop(self):
            self.stops += 1
            return 42 if self.stops == 2 else 0
    api = StopFailure()
    source = RedPitayaWaveformSource(config(), rp_api=api, sleep=lambda _: None)
    source.open()
    with pytest.raises(WaveformCaptureError, match="Capture STOP") as captured:
        source.capture(1, threading.Event())
    source.close()
    assert captured.value.partial.count == 1
    np.testing.assert_array_equal(captured.value.partial.channels[2][0], np.arange(8) + 100)


@pytest.mark.parametrize("changes", [dict(channels=(3,)), dict(trigger_channel=4),
    dict(sample_rate_hz=100e6), dict(window_seconds=1)])
def test_unsupported_hardware_requests_fail_before_open(changes):
    with pytest.raises(ValueError):
        RedPitayaWaveformSource(config(**changes), rp_api=Api())
