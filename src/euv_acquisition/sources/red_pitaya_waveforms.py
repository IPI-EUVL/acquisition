"""Finite simultaneous captures using the documented Red Pitaya acquisition API.

Reference: https://redpitaya.readthedocs.io/en/latest/appsFeatures/remoteControl/command_list/commands-acq.html
"""
from __future__ import annotations

import importlib
import math
import threading
import time

import numpy as np

from euv_acquisition.waveforms import WaveformBatch, WaveformCaptureError, validate_count


class RedPitayaWaveformSource:
    def __init__(self, config, *, rp_api=None, clock=time.monotonic, unix_time_ns=time.time_ns,
                 sleep=time.sleep, adc_rate_hz=125_000_000.0, buffer_samples=16_384):
        if config.waveform_mode != "individual":
            raise ValueError("This Red Pitaya backend supports individual waveforms only; scope averaging requires MXO.")
        self.config, self._rp = config, rp_api
        self._clock, self._now_ns, self._sleep = clock, unix_time_ns, sleep
        self._buffer_samples = buffer_samples
        factor = adc_rate_hz / config.sample_rate_hz
        self._decimation = round(factor)
        if not math.isclose(factor, self._decimation, rel_tol=1e-10) or self._decimation not in (1, 2, 4, 8) and not 16 <= self._decimation <= 65536:
            raise ValueError("Requested sample rate is not an available Red Pitaya decimation rate.")
        if config.sample_count > buffer_samples:
            raise ValueError(f"Capture window exceeds the {buffer_samples}-sample Red Pitaya buffer.")
        if any(channel not in (1, 2) for channel in config.channels) or config.trigger_channel not in (1, 2, "external"):
            raise ValueError("This Red Pitaya backend supports input channels 1 and 2, with channel or external triggering.")
        self._opened = False
        self._external_threshold_set = False
        self._stop = threading.Event()

    def _call(self, name, *args):
        result = getattr(self._rp, name)(*args)
        status = result[0] if isinstance(result, (list, tuple)) else result
        if status != self._rp.RP_OK:
            raise RuntimeError(f"{name} failed with status {status}.")
        return result[1] if isinstance(result, (list, tuple)) and len(result) > 1 else None

    def open(self):
        if self._opened:
            raise RuntimeError("Red Pitaya waveform source is already open.")
        if self._rp is None:
            self._rp = importlib.import_module("rp")
        self._stop.clear()
        self._call("rp_Init")
        self._opened = True
        try:
            self._call("rp_AcqReset")
            self._call("rp_AcqSetDecimationFactor", self._decimation)
            # Decimation may select the sampling cadence; it must not average
            # multiple ADC values or multiple shots into the retained samples.
            self._call("rp_AcqSetAveraging", False)
            self._call("rp_AcqSetTriggerDelayDirect", self.config.sample_count - self.config.pretrigger_samples)
            if self.config.trigger_channel != "external":
                channel = getattr(self._rp, f"RP_CH_{self.config.trigger_channel}")
                self._call("rp_AcqSetTriggerLevel", channel, self.config.trigger_level_volts)
            elif hasattr(self._rp, "rp_SetExternalTriggerLevel"):
                self._call("rp_SetExternalTriggerLevel", self.config.trigger_level_volts)
                self._external_threshold_set = True
        except BaseException:
            self.close()
            raise

    def capture(self, count, cancel_event):
        validate_count(count)
        if not self._opened:
            raise RuntimeError("Red Pitaya waveform source is not open.")
        channels = {channel: [] for channel in self.config.channels}
        stamps = []
        deadline = self._clock() + self.config.timeout_seconds
        trigger = "EXT" if self.config.trigger_channel == "external" else {1: "CHA", 2: "CHB"}[self.config.trigger_channel]
        edge = "PE" if self.config.trigger_slope == "positive" else "NE"

        def cancelled():
            return cancel_event.is_set() or self._stop.is_set()

        def result():
            return WaveformBatch(
                {c: np.asarray(v, dtype=np.float32).reshape(-1, self.config.sample_count) for c, v in channels.items()},
                self.config.time_seconds, np.asarray(stamps, dtype=np.int64),
                {"requested_count": count, "cancelled": cancelled(), "decimation": self._decimation,
                 "voltage_reference": "instrument_input", "timestamp_basis": "host_trigger_observed",
                 "trigger_level_applied": self.config.trigger_channel != "external" or self._external_threshold_set,
                 "sample_rate_hz": self.config.sample_rate_hz})

        failure = None
        try:
            for _ in range(count):
                if cancelled():
                    break
                self._call("rp_AcqSetTriggerSrc", self._rp.RP_TRIG_SRC_DISABLED)
                self._call("rp_AcqStart")
                # Fill the pretrigger portion before enabling the trigger.
                self._sleep(max(.001, self.config.pretrigger_seconds))
                if cancelled():
                    break
                self._call("rp_AcqSetTriggerSrc", getattr(self._rp, f"RP_TRIG_SRC_{trigger}_{edge}"))
                while not cancelled():
                    if self._clock() >= deadline:
                        raise TimeoutError(f"Timed out after capturing {len(stamps)} of {count} waveforms.")
                    if self._call("rp_AcqGetTriggerState") == self._rp.RP_TRIG_STATE_TRIGGERED:
                        break
                    self._sleep(.001)
                if cancelled():
                    break
                stamp = self._now_ns()
                while not self._call("rp_AcqGetBufferFillState"):
                    if cancelled():
                        break
                    if self._clock() >= deadline:
                        raise TimeoutError("Timed out waiting for the Red Pitaya posttrigger buffer.")
                    self._sleep(.001)
                if cancelled():
                    break
                self._call("rp_AcqStop")
                pointer = self._call("rp_AcqGetWritePointerAtTrig")
                if not isinstance(pointer, int) or not 0 <= pointer < self._buffer_samples:
                    raise ValueError("Red Pitaya returned an invalid trigger pointer.")
                start = (pointer - self.config.pretrigger_samples) % self._buffer_samples
                shot = {}
                for channel in channels:
                    buffer = np.empty(self.config.sample_count, dtype=np.float32)
                    self._call("rp_AcqGetDataVNP", getattr(self._rp, f"RP_CH_{channel}"), start, buffer)
                    shot[channel] = buffer
                for channel in channels:
                    channels[channel].append(shot[channel])
                stamps.append(stamp)
        except Exception as exc:
            failure = str(exc)
        try:
            self._call("rp_AcqStop")
        except Exception as exc:
            failure = (failure + "; " if failure else "") + f"Capture STOP failed: {exc}"
        if failure is not None:
            raise WaveformCaptureError(failure, result())
        return result()

    def stop(self):
        self._stop.set()

    def close(self):
        self.stop()
        if self._opened:
            try:
                self._call("rp_AcqStop")
            finally:
                self._call("rp_Release")
                self._opened = False
