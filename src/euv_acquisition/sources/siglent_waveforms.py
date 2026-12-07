"""Finite multi-channel SDS captures using the documented sequence protocol.

See SIGLENT SDS Series Programming Guide, waveform commands and the
"Read Sequence Waveform Data" example. This shares the existing timestamp
decoder, while retaining every WORD sample and the actual pretrigger axis.
https://www.siglenteu.com/download/17659/
"""
from __future__ import annotations

import base64
import importlib
import math
import struct
import threading
import time

import numpy as np

from euv_acquisition.sources.siglent import SiglentPulseSource
from euv_acquisition.waveforms import WaveformBatch, WaveformCaptureError, validate_count


def _resource_manager():
    return importlib.import_module("pyvisa").ResourceManager()


class SiglentWaveformSource:
    _EPOCH0 = SiglentPulseSource._EPOCH0

    def __init__(self, config, *, resource_name, resource_manager_factory=_resource_manager,
                 clock=time.monotonic, poll_seconds=0.02, timeout_milliseconds=5000):
        if config.waveform_mode != "individual":
            raise ValueError("This Siglent backend supports individual waveforms only; scope averaging requires MXO.")
        if not isinstance(resource_name, str) or not resource_name.strip():
            raise ValueError("Siglent VISA resource name cannot be empty.")
        if not math.isfinite(poll_seconds) or poll_seconds <= 0:
            raise ValueError("Siglent polling interval must be positive and finite.")
        if isinstance(timeout_milliseconds, bool) or not isinstance(timeout_milliseconds, int) or timeout_milliseconds < 1:
            raise ValueError("Siglent transport timeout must be a positive integer.")
        self.config = config
        self._resource_name, self._manager_factory = resource_name, resource_manager_factory
        self._clock, self._poll_seconds, self._timeout_ms = clock, poll_seconds, timeout_milliseconds
        self._manager = self._scope = None
        self._stop = threading.Event()
        self._identity = ""

    def open(self):
        if self._scope is not None:
            raise RuntimeError("Siglent waveform source is already open.")
        self._stop.clear()
        try:
            self._manager = self._manager_factory()
            self._scope = self._manager.open_resource(self._resource_name)
            self._scope.write_termination = "\n"
            self._scope.read_termination = None
            self._scope.timeout = self._timeout_ms
            self._scope.chunk_size = 1024 * 1024
            self._identity = self._scope.query("*IDN?").strip()
            fields = self._identity.upper().split(",")
            if len(fields) < 2 or "SIGLENT" not in fields[0] or not fields[1].strip().startswith("SDS"):
                raise ValueError(f"Expected a Siglent SDS oscilloscope; received {self._identity!r}.")
            self._configure()
        except BaseException:
            self._close_transport()
            raise

    def _configure(self):
        cfg = self.config
        commands = [":STOP", ":ACQuire:TYPE NORMal", ":ACQuire:MMANagement FSRate",
                    f":TIMebase:SCALe {cfg.window_seconds / 10:.17g}",
                    f":ACQuire:SRATe {cfg.sample_rate_hz:.17g}",
                    ":TIMebase:REFerence DELay", ":TIMebase:REFerence:POSition 50",
                    f":TIMebase:DELay {cfg.window_seconds / 2 - cfg.pretrigger_seconds:.17g}",
                    ":TRIGger:TYPE EDGE", ":TRIGger:EDGE:HOLDoff OFF",
                    f":TRIGger:EDGE:SOURce {'EX' if cfg.trigger_channel == 'external' else 'C' + str(cfg.trigger_channel)}",
                    f":TRIGger:EDGE:LEVel {cfg.trigger_level_volts:.17g}",
                    f":TRIGger:EDGE:SLOPe {'RISing' if cfg.trigger_slope == 'positive' else 'FALLing'}",
                    ":WAVeform:WIDTh WORD", ":WAVeform:BYTeorder LSB",
                    ":WAVeform:INTerval 1", ":WAVeform:STARt 0", ":WAVeform:POINt 0",
                    ":ACQuire:SEQuence ON"]
        commands.extend(f":CHANnel{channel}:SWITch ON" for channel in cfg.channels)
        for command in commands:
            self._scope.write(command)
        self._sync()
        rate = float(self._scope.query(":ACQuire:SRATe?"))
        if not math.isclose(rate, cfg.sample_rate_hz, rel_tol=1e-8):
            raise ValueError(f"Siglent actual sample rate is {rate:g} Hz; requested {cfg.sample_rate_hz:g} Hz.")
        timebase = float(self._scope.query(":TIMebase:SCALe?"))
        if not math.isclose(timebase * 10, cfg.window_seconds, rel_tol=1e-8):
            raise ValueError(f"Siglent actual capture window is {timebase * 10:g} s; requested {cfg.window_seconds:g} s.")
        if self._scope.query(":ACQuire:TYPE?").strip().upper() not in ("NORM", "NORMAL"):
            raise ValueError("Siglent did not enter normal, unaveraged acquisition mode.")
        self._check_units()

    def _check_units(self):
        for channel in self.config.channels:
            unit = self._scope.query(f":CHANnel{channel}:UNIT?").strip().upper()
            if unit != "V":
                raise ValueError(f"Siglent channel {channel} exports {unit!r}; waveform capture requires volts.")

    def _sync(self):
        if self._scope.query("*OPC?").strip() != "1":
            raise RuntimeError("Siglent did not acknowledge command completion.")

    def _read_block(self, command):
        self._scope.write(command)
        response = bytes(self._scope.read_raw())
        start = response.find(b"#")
        if not 0 <= start <= 64 or start + 2 > len(response):
            raise ValueError("Siglent returned no IEEE definite-length block header.")
        digit = response[start + 1:start + 2]
        if digit not in b"123456789":
            raise ValueError("Siglent returned an invalid IEEE block length.")
        digits = int(digit)
        data_start = start + 2 + digits
        try:
            length = int(response[start + 2:data_start])
        except ValueError as exc:
            raise ValueError("Siglent returned an invalid IEEE block size.") from exc
        if length < 0 or len(response) < data_start + length or response[data_start + length:].strip(b"\r\n"):
            raise ValueError("Siglent binary block length does not match its response.")
        return response[data_start:data_start + length]

    @staticmethod
    def _preamble(descriptor):
        if len(descriptor) < 346 or not descriptor.startswith(b"WAVEDESC"):
            raise ValueError("Siglent returned an invalid WAVEDESC preamble.")
        fields = {"width": (0x20, "H"), "order": (0x22, "H"), "points": (0x74, "I"),
                  "first_point": (0x84, "I"), "interval_points": (0x88, "I"),
                  "read_frames": (0x90, "I"), "total_frames": (0x94, "I"),
                  "vertical_gain": (0x9c, "f"), "vertical_offset": (0xa0, "f"),
                  "code_per_div": (0xa4, "f"), "adc_bits": (0xac, "H"),
                  "sample_interval_seconds": (0xb0, "f"), "horizontal_offset_seconds": (0xb4, "d"),
                  "probe_attenuation": (0x148, "f"), "wave_source": (0x158, "H")}
        value = {name: struct.unpack_from("<" + fmt, descriptor, offset)[0]
                 for name, (offset, fmt) in fields.items()}
        if value["width"] != 1 or value["order"] not in (0, 1):
            raise ValueError("Siglent did not return the requested WORD format.")
        if value["first_point"] != 0 or value["interval_points"] != 1:
            raise ValueError("Siglent waveform is cropped or decimated; full samples are required.")
        if value["points"] < 2 or value["read_frames"] > value["total_frames"]:
            raise ValueError("Siglent preamble has invalid frame dimensions.")
        for key in ("vertical_gain", "vertical_offset", "code_per_div", "sample_interval_seconds",
                    "horizontal_offset_seconds", "probe_attenuation"):
            if not math.isfinite(value[key]):
                raise ValueError(f"Siglent preamble {key} is not finite.")
        if any(value[key] <= 0 for key in ("vertical_gain", "code_per_div", "sample_interval_seconds", "probe_attenuation")):
            raise ValueError("Siglent waveform scaling must be positive.")
        if len(descriptor) < 346 + 16 * value["read_frames"]:
            raise ValueError("Siglent preamble is missing frame timestamps.")
        return value

    def _decode(self, descriptor, payload, timebase):
        meta = self._preamble(descriptor)
        expected = meta["points"] * meta["read_frames"] * 2
        if len(payload) != expected:
            raise ValueError(f"Siglent returned {len(payload)} waveform bytes; expected {expected}.")
        raw = np.frombuffer(payload, dtype=">i2" if meta["order"] else "<i2")
        # WORD samples are signed and left-aligned. The full container and the
        # reported code-per-division scale preserve all bits without shifting.
        volts = raw.reshape(meta["read_frames"], meta["points"]).astype(np.float64)
        volts *= meta["vertical_gain"] * meta["probe_attenuation"] / meta["code_per_div"]
        volts -= meta["vertical_offset"] * meta["probe_attenuation"]
        times = (np.arange(meta["points"], dtype=np.float64) * meta["sample_interval_seconds"]
                 + meta["horizontal_offset_seconds"] - 5 * timebase)
        stamps = np.asarray(SiglentPulseSource._epochs_ns_from_preamble(self, descriptor, meta["read_frames"]),
                            dtype=np.int64)
        if len(stamps) > 1 and not np.all(np.diff(stamps) > 0):
            raise ValueError("Siglent frame timestamps are not strictly increasing.")
        return times, volts, stamps, meta

    def capture(self, count, cancel_event):
        validate_count(count)
        if self._scope is None:
            raise RuntimeError("Siglent waveform source is not open.")
        axis = self.config.time_seconds
        arrays = {channel: [] for channel in self.config.channels}
        timestamps, preambles = [], []
        metadata = {"instrument": self._identity, "visa_resource": self._resource_name,
                    "requested_count": count, "cancelled": False,
                    "voltage_reference": "probe_tip", "probe_scaling_applied": True,
                    "timestamp_basis": "instrument_local_calendar_without_timezone",
                    "waveform_interval": 1}

        def batch():
            return WaveformBatch({channel: np.concatenate(parts, axis=0) if parts else np.empty((0, len(axis)), dtype=np.float64)
                                  for channel, parts in arrays.items()}, axis,
                                 np.concatenate(timestamps) if timestamps else np.empty(0, dtype=np.int64),
                                 dict(metadata, preambles=preambles))

        if cancel_event.is_set() or self._stop.is_set():
            metadata["cancelled"] = True
            return batch()
        error = None
        try:
            self._check_units()
            self._scope.write(":ACQuire:SEQuence ON")
            self._scope.write(f":ACQuire:SEQuence:COUNt {count}")
            self._sync()
            actual_count = int(self._scope.query(":ACQuire:SEQuence:COUNt?"))
            if actual_count != count:
                raise ValueError(f"Siglent accepted {actual_count} segments instead of {count}; check acquisition memory.")
            self._scope.write(":TRIGger:MODE SINGle")
            self._scope.write(":TRIGger:RUN")
            deadline = self._clock() + self.config.timeout_seconds
            while True:
                if cancel_event.is_set() or self._stop.is_set():
                    metadata["cancelled"] = True
                    self._scope.write(":STOP")
                    self._sync()
                    break
                if self._clock() >= deadline:
                    error = "Siglent timed out waiting for the requested triggered acquisitions."
                    self._scope.write(":STOP")
                    self._sync()
                    break
                if self._scope.query(":TRIGger:STATus?").strip().upper() == "STOP":
                    break
                cancel_event.wait(self._poll_seconds)
            timebase = float(self._scope.query(":TIMebase:SCALe?"))
            if not math.isfinite(timebase) or timebase <= 0:
                raise ValueError("Siglent returned an invalid timebase.")
            metadata["timebase_seconds_per_division"] = timebase
            offset, total = 0, None
            while total is None or offset < total:
                piece, piece_headers, piece_stamps, piece_axis, piece_count = {}, {}, None, None, None
                for channel in arrays:
                    self._scope.write(f":WAVeform:SOURce C{channel}")
                    self._scope.write(f":WAVeform:SEQuence 0,{offset + 1}")
                    descriptor = self._read_block(":WAVeform:PREamble?")
                    meta = self._preamble(descriptor)
                    if meta["wave_source"] != channel - 1:
                        raise ValueError(f"Siglent returned the wrong waveform for channel {channel}.")
                    if total is None:
                        total = meta["total_frames"]
                        metadata["available_count"] = total
                        if total > count:
                            raise ValueError("Siglent returned more frames than requested.")
                        if total != count and not metadata["cancelled"] and error is None:
                            error = f"Siglent captured {total} of {count} requested frames."
                    if meta["total_frames"] != total:
                        raise ValueError("Siglent channels report different acquisition counts.")
                    if total == 0:
                        break
                    if not 0 < meta["read_frames"] <= total - offset:
                        raise ValueError("Siglent returned an invalid sequence transfer count.")
                    payload = self._read_block(":WAVeform:DATA?")
                    times, volts, stamps, meta = self._decode(descriptor, payload, timebase)
                    if piece_axis is None:
                        piece_axis, piece_stamps, piece_count = times, stamps, len(stamps)
                    elif not np.array_equal(times, piece_axis) or not np.array_equal(stamps, piece_stamps):
                        raise ValueError("Siglent channel time axes or frame timestamps do not match.")
                    piece[channel] = volts
                    piece_headers[str(channel)] = dict(meta, descriptor_base64=base64.b64encode(descriptor).decode("ascii"))
                if total == 0:
                    break
                if offset and (not np.array_equal(axis, piece_axis) or piece_stamps[0] <= timestamps[-1][-1]):
                    raise ValueError("Siglent waveform timing changed between transfer chunks.")
                axis = piece_axis
                for channel in arrays:
                    arrays[channel].append(piece[channel])
                timestamps.append(piece_stamps)
                preambles.append(piece_headers)
                offset += piece_count
            result = batch()
            if error:
                raise WaveformCaptureError(error, result)
            return result
        except WaveformCaptureError:
            raise
        except Exception as exc:
            try:
                self._scope.write(":STOP")
            except Exception:
                pass
            raise WaveformCaptureError(f"Siglent capture failed: {exc}", batch()) from exc

    def stop(self):
        self._stop.set()

    def close(self):
        self._stop.set()
        error = None
        if self._scope is not None:
            try:
                self._scope.write(":STOP")
                self._scope.write(":ACQuire:SEQuence OFF")
                self._sync()
            except Exception as exc:
                error = exc
        close_error = self._close_transport()
        if error is not None:
            raise error
        if close_error is not None:
            raise close_error

    def _close_transport(self):
        error = None
        for transport in (self._scope, self._manager):
            if transport is not None:
                try:
                    transport.close()
                except Exception as exc:
                    error = error or exc
        self._scope = self._manager = None
        return error
