"""Finite, simultaneous waveform captures independent of photodiode analysis."""
from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import math
from typing import Protocol
import threading

import numpy as np


@dataclass(frozen=True)
class WaveformCaptureConfig:
    channels: tuple[int, ...]
    sample_rate_hz: float
    window_seconds: float
    pretrigger_seconds: float
    trigger_channel: int | str
    trigger_level_volts: float
    trigger_slope: str = "positive"
    timeout_seconds: float = 60.0
    waveform_mode: str = "individual"
    averaging_count: int = 1

    def __post_init__(self):
        channels = tuple(self.channels)
        if not channels or len(set(channels)) != len(channels) or any(
            isinstance(c, bool) or not isinstance(c, int) or not 1 <= c <= 4 for c in channels
        ):
            raise ValueError("Capture channels must be distinct channel numbers from 1 through 4.")
        object.__setattr__(self, "channels", channels)
        for name in ("sample_rate_hz", "window_seconds", "pretrigger_seconds", "trigger_level_volts", "timeout_seconds"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError(f"{name} must be finite.")
        if self.sample_rate_hz <= 0 or self.window_seconds <= 0 or self.timeout_seconds <= 0:
            raise ValueError("Sample rate, capture window, and timeout must be positive.")
        if not 0 <= self.pretrigger_seconds < self.window_seconds or self.sample_count < 2:
            raise ValueError("Pretrigger must be within a capture window of at least two samples.")
        if self.trigger_channel != "external" and (
            isinstance(self.trigger_channel, bool) or not isinstance(self.trigger_channel, int)
            or self.trigger_channel not in (1, 2, 3, 4)
        ):
            raise ValueError("Trigger channel must be 1 through 4, or external.")
        if self.trigger_slope not in ("positive", "negative"):
            raise ValueError("Trigger slope must be positive or negative.")
        if self.waveform_mode not in ("individual", "average"):
            raise ValueError("Waveform mode must be individual or average.")
        validate_count(self.averaging_count)
        if self.waveform_mode == "individual" and self.averaging_count != 1:
            raise ValueError("Individual waveforms require averaging_count=1.")

    @property
    def sample_count(self):
        return int(round(self.sample_rate_hz * self.window_seconds))

    @property
    def pretrigger_samples(self):
        return int(round(self.sample_rate_hz * self.pretrigger_seconds))

    @property
    def time_seconds(self):
        return (np.arange(self.sample_count, dtype=np.float64) - self.pretrigger_samples) / self.sample_rate_hz

    def to_dict(self):
        value = asdict(self)
        value["channels"] = list(self.channels)
        return value

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict) or set(value) - set(cls.__dataclass_fields__):
            raise ValueError("Waveform capture configuration has unknown fields.")
        return cls(**value)


@dataclass(frozen=True)
class WaveformBatch:
    channels: dict[int, np.ndarray]
    time_seconds: np.ndarray
    captured_at_unix_ns: np.ndarray
    metadata: dict

    def __post_init__(self):
        times = np.asarray(self.time_seconds)
        stamps = np.asarray(self.captured_at_unix_ns)
        if times.ndim != 1 or len(times) < 2 or not np.isfinite(times).all() or not np.all(np.diff(times) > 0):
            raise ValueError("Waveform time axis must contain increasing finite sample times.")
        if (stamps.ndim != 1 or stamps.dtype.kind not in "iu" or np.any(stamps < 0)
                or np.any(stamps > np.iinfo(np.int64).max)):
            raise ValueError("Waveform timestamps must contain non-negative integer nanoseconds.")
        if not self.channels:
            raise ValueError("Waveform batch must identify at least one channel.")
        for channel, samples in self.channels.items():
            values = np.asarray(samples)
            if isinstance(channel, bool) or not isinstance(channel, int) or channel not in (1, 2, 3, 4):
                raise ValueError("Invalid waveform channel.")
            if values.shape != (len(stamps), len(times)) or values.dtype.kind != "f" or not np.isfinite(values).all():
                raise ValueError("Each channel must contain finite floating-point volts with shape (shots, samples).")
        if not isinstance(self.metadata, dict):
            raise ValueError("Waveform metadata must be an object.")
        json.dumps(self.metadata, allow_nan=False)
        object.__setattr__(self, "channels", {c: np.ascontiguousarray(v) for c, v in self.channels.items()})
        object.__setattr__(self, "time_seconds", np.asarray(times, dtype=np.float64))
        object.__setattr__(self, "captured_at_unix_ns", np.asarray(stamps, dtype=np.int64))

    @property
    def count(self):
        return len(self.captured_at_unix_ns)


class WaveformCaptureError(RuntimeError):
    """Failed capture with any already-read waveforms preserved for the caller."""
    def __init__(self, message, partial: WaveformBatch | None = None):
        super().__init__(message)
        self.partial = partial


def validate_averaging_metadata(batch, config, *, require_complete=False):
    """Validate provenance and return the contributing count for each saved record."""
    if config.waveform_mode == "individual":
        if batch.metadata.get("waveform_mode", "individual") != "individual":
            raise ValueError("An individual-waveform request returned averaged data.")
        requested = batch.metadata.get("averaging_count_requested", 1)
        confirmed = batch.metadata.get("averaging_counts_confirmed", [1] * batch.count)
        if (isinstance(requested, bool) or not isinstance(requested, int) or requested != 1
                or not isinstance(confirmed, list) or len(confirmed) != batch.count
                or any(isinstance(n, bool) or not isinstance(n, int) or n != 1 for n in confirmed)):
            raise ValueError("Individual waveforms contain inconsistent averaging counts.")
        return [1] * batch.count
    confirmed = batch.metadata.get("averaging_counts_confirmed")
    requested = batch.metadata.get("averaging_count_requested")
    if (batch.metadata.get("waveform_mode") != "average"
            or isinstance(requested, bool) or not isinstance(requested, int) or requested != config.averaging_count
            or not isinstance(confirmed, list) or len(confirmed) != batch.count
            or any(isinstance(n, bool) or not isinstance(n, int)
                   or not 1 <= n <= config.averaging_count for n in confirmed)):
        raise ValueError("Averaged waveforms do not contain valid confirmed averaging counts.")
    if require_complete and any(n != config.averaging_count for n in confirmed):
        raise ValueError(f"Incomplete waveform average: requested {config.averaging_count}, confirmed {confirmed}.")
    return confirmed


class WaveformSource(Protocol):
    def open(self) -> None: ...
    def capture(self, count: int, cancel_event: threading.Event) -> WaveformBatch: ...
    def stop(self) -> None: ...
    def close(self) -> None: ...


def validate_count(count):
    if isinstance(count, bool) or not isinstance(count, int) or count < 1:
        raise ValueError("Waveform count must be a positive integer.")


class SimulatedWaveformSource:
    def __init__(self, config, *, seed=1, shot_interval_seconds=0.0, clock=None):
        import time
        self.config = config
        self.seed, self.shot_interval_seconds = seed, shot_interval_seconds
        self._now_ns = clock or time.time_ns
        self._opened = False
        self._stop = threading.Event()

    def open(self):
        self._stop.clear()
        self._opened = True

    def capture(self, count, cancel_event):
        validate_count(count)
        if not self._opened:
            raise RuntimeError("Simulated waveform source is not open.")
        rng = np.random.default_rng(self.seed)
        axis = self.config.time_seconds
        signals = {c: [] for c in self.config.channels}
        stamps = []
        confirmed = []
        pulse = np.exp(-((axis - self.config.window_seconds * .2) / (self.config.window_seconds * .08)) ** 2)
        for shot in range(count):
            if cancel_event.is_set() or self._stop.is_set():
                break
            sums = {channel: np.zeros(len(axis), dtype=np.float64) for channel in signals}
            acquired = 0
            for _ in range(self.config.averaging_count):
                if cancel_event.is_set() or self._stop.is_set():
                    break
                for channel in signals:
                    sums[channel] += pulse * channel * .01 + rng.normal(0, .0001, len(axis))
                acquired += 1
                if self.shot_interval_seconds:
                    cancel_event.wait(self.shot_interval_seconds)
            if not acquired:
                break
            for channel in signals:
                signals[channel].append((sums[channel] / acquired).astype(np.float32))
            stamps.append(self._now_ns())
            confirmed.append(acquired)
        return WaveformBatch({c: np.asarray(v, dtype=np.float32).reshape(-1, len(axis)) for c, v in signals.items()},
                             axis, np.asarray(stamps, dtype=np.int64),
                             {"simulated": True, "requested_count": count,
                              "cancelled": cancel_event.is_set() or self._stop.is_set() or len(stamps) < count,
                              "waveform_mode": self.config.waveform_mode,
                              "averaging_count_requested": self.config.averaging_count,
                              "averaging_counts_confirmed": confirmed,
                              "voltage_reference": "instrument_input", "timestamp_basis": "host_observed"})

    def stop(self):
        self._stop.set()

    def close(self):
        self.stop()
        self._opened = False
