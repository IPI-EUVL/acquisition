"""Finite, unaveraged MXO 4 history captures.

SCPI commands follow R&S MXO 4 User Manual 1335.5337.02-20,
sections 18.7, 18.9, 18.10, 18.12.3 and 18.13 (waveform export).
https://scdn.rohde-schwarz.com/ur/pws/dl_downloads/pdm/cl_manuals/user_manual/1335_5337_01/MXO4_UserManual_en_20.pdf
"""
from __future__ import annotations

import importlib
import math
import threading
import time

import numpy as np

from euv_acquisition.waveforms import WaveformBatch, WaveformCaptureError, validate_count


def _resource_manager():
    return importlib.import_module("pyvisa").ResourceManager()


class MxoWaveformSource:
    def __init__(self, config, *, resource_name, resource_manager_factory=_resource_manager,
                 clock=time.monotonic, unix_time_ns=time.time_ns, poll_seconds=0.02,
                 timeout_milliseconds=5000):
        if not isinstance(resource_name, str) or not resource_name.strip():
            raise ValueError("MXO VISA resource name cannot be empty.")
        if not math.isfinite(poll_seconds) or poll_seconds <= 0:
            raise ValueError("MXO polling interval must be positive and finite.")
        if isinstance(timeout_milliseconds, bool) or not isinstance(timeout_milliseconds, int) or timeout_milliseconds < 1:
            raise ValueError("MXO transport timeout must be a positive integer.")
        if config.sample_count < 1000 or config.sample_count % 2:
            raise ValueError("MXO record length must be an even number of at least 1000 samples.")
        self.config = config
        self._resource_name, self._manager_factory = resource_name, resource_manager_factory
        self._clock, self._unix_time_ns = clock, unix_time_ns
        self._poll_seconds, self._timeout_ms = poll_seconds, timeout_milliseconds
        self._manager = self._scope = None
        self._stop = threading.Event()
        self._identity = ""
        self._channel_metadata = {}

    def open(self):
        if self._scope is not None:
            raise RuntimeError("MXO waveform source is already open.")
        self._stop.clear()
        try:
            self._manager = self._manager_factory()
            self._scope = self._manager.open_resource(self._resource_name)
            self._scope.write_termination = "\n"
            self._scope.read_termination = "\n"
            self._scope.timeout = self._timeout_ms
            self._identity = self._scope.query("*IDN?").strip()
            fields = self._identity.upper().split(",")
            if len(fields) < 2 or not fields[1].strip().startswith("MXO4"):
                raise ValueError(f"Expected an MXO 4 oscilloscope; received {self._identity!r}.")
            self._configure()
        except BaseException:
            self._close_transport()
            raise

    def _configure(self):
        cfg = self.config
        commands = ["STOP", "ACQuire:HISTory:STATe OFF", "ACQuire:TYPE SAMPle",
                    "HDEFinition:STATe OFF", "TIMebase:ROLL:ENABle OFF",
                    "ACQuire:POINts:MODE MANual", f"ACQuire:POINts {cfg.sample_count}",
                    "ACQuire:SRATe:MODE MANual", f"ACQuire:SRATe {cfg.sample_rate_hz:.17g}",
                    f"TIMebase:RANGe {cfg.window_seconds:.17g}",
                    "TIMebase:REFerence 50",
                    f"TIMebase:HORizontal:POSition {cfg.window_seconds / 2 - cfg.pretrigger_seconds:.17g}",
                    "TRIGger:MODE NORMal", "TRIGger:MEVents:MODE SINGle",
                    "ACQuire:SEGMented:STATe ON", "ACQuire:SEGMented:MAX OFF",
                    "FORMat:DATA REAL,64", "FORMat:BORDer LSBFirst",
                    "EXPort:WAVeform:SCOPe ALL"]
        commands.extend(f"CHANnel{channel}:STATe ON" for channel in cfg.channels)
        if cfg.trigger_channel == "external":
            commands.extend(["TRIGger:EVENt1:TYPE ANEDge", "TRIGger:EVENt1:SOURce EXTernanalog",
                             f"TRIGger:ANEDge:LEVel {cfg.trigger_level_volts:.17g}"])
        else:
            commands.extend(["TRIGger:EVENt1:TYPE EDGE", f"TRIGger:EVENt1:SOURce C{cfg.trigger_channel}",
                             f"TRIGger:EVENt1:LEVel{cfg.trigger_channel} {cfg.trigger_level_volts:.17g}"])
        commands.append(f"TRIGger:EVENt1:EDGE:SLOPe {cfg.trigger_slope}")
        for command in commands:
            self._scope.write(command)
        self._sync()
        self._check_errors("configuration")
        actual_rate = float(self._scope.query("ACQuire:SRReal?"))
        if not math.isclose(actual_rate, cfg.sample_rate_hz, rel_tol=1e-8):
            raise ValueError(f"MXO actual sample rate is {actual_rate:g} Hz; requested {cfg.sample_rate_hz:g} Hz.")
        if int(self._scope.query("ACQuire:POINts?")) != cfg.sample_count:
            raise ValueError("MXO did not accept the requested record length.")
        self._channel_metadata = {str(channel): self._read_channel_metadata(channel) for channel in cfg.channels}
        self._check_errors("channel metadata")

    def _read_channel_metadata(self, channel):
        scope = self._scope
        mode = scope.query(f"PROBe{channel}:SETup:ATTenuation:MODE?").strip().upper()
        query = "MANual?" if mode in ("MAN", "MANUAL") else "AUTO?"
        attenuation = float(scope.query(f"PROBe{channel}:SETup:ATTenuation:{query}"))
        unit = scope.query(f"PROBe{channel}:SETup:ATTenuation:UNIT?").strip().strip('"').upper()
        user_unit = scope.query(f"CHANnel{channel}:UDUNit?").strip().upper()
        if user_unit in ("1", "ON"):
            unit = scope.query(f"PROBe{channel}:SETup:ADVanced:UNIT?").strip().strip('"').upper()
        if unit != "V":
            raise ValueError(f"MXO channel {channel} exports {unit!r}, but waveform acquisition requires volts.")
        if not math.isfinite(attenuation) or attenuation <= 0:
            raise ValueError(f"MXO channel {channel} reported invalid probe attenuation.")
        return {"probe_attenuation": attenuation, "probe_attenuation_mode": mode,
                "units": unit, "external_attenuation": scope.query(f"CHANnel{channel}:EATTenuation?").strip(),
                "external_attenuation_scale": scope.query(f"CHANnel{channel}:EATScale?").strip(),
                "scale": scope.query(f"CHANnel{channel}:SCALe?").strip(),
                "offset": scope.query(f"CHANnel{channel}:OFFSet?").strip(),
                "inverted": scope.query(f"CHANnel{channel}:INVert?").strip(),
                "coupling": scope.query(f"CHANnel{channel}:COUPling?").strip()}

    def _sync(self):
        if self._scope.query("*OPC?").strip() != "1":
            raise RuntimeError("MXO did not acknowledge command completion.")

    def _check_errors(self, operation):
        reply = self._scope.query("SYSTem:ERRor?").strip()
        try:
            code = int(reply.split(",", 1)[0])
        except ValueError as exc:
            raise RuntimeError(f"Invalid MXO error reply during {operation}: {reply!r}.") from exc
        if code:
            raise RuntimeError(f"MXO rejected {operation}: {reply}.")

    def capture(self, count, cancel_event):
        validate_count(count)
        if count > 16777215:
            raise ValueError("MXO acquisition count exceeds the instrument limit.")
        if self._scope is None:
            raise RuntimeError("MXO waveform source is not open.")
        signals = {channel: [] for channel in self.config.channels}
        axis, headers, relative, dates = None, [], [], []
        metadata = {"instrument": self._identity, "visa_resource": self._resource_name, "requested_count": count,
                    "voltage_reference": "probe_tip", "probe_scaling_applied": True,
                    "timestamp_basis": "host_completion_anchored_instrument_relative",
                    "channel_settings": self._channel_metadata, "cancelled": False}
        latest_ns = self._unix_time_ns()

        def batch():
            times = self.config.time_seconds if axis is None else axis
            stamps = np.asarray([latest_ns + int(round(value * 1e9)) for value in relative], dtype=np.int64)
            return WaveformBatch({channel: np.asarray(rows, dtype=np.float64).reshape(-1, len(times))
                                  for channel, rows in signals.items()}, times, stamps,
                                 dict(metadata, headers=headers, instrument_relative_seconds=relative,
                                      instrument_iso_dates=dates))

        if cancel_event.is_set() or self._stop.is_set():
            metadata["cancelled"] = True
            return batch()
        error = None
        try:
            self._scope.write("ACQuire:HISTory:STATe OFF")
            self._scope.write(f"ACQuire:COUNt {count}")
            self._sync()
            self._check_errors("acquisition count")
            self._channel_metadata = {str(channel): self._read_channel_metadata(channel)
                                      for channel in self.config.channels}
            metadata["channel_settings"] = self._channel_metadata
            self._check_errors("capture channel metadata")
            self._scope.query("*ESR?")
            self._scope.write("SINGle;*OPC")
            deadline = self._clock() + self.config.timeout_seconds
            while True:
                if cancel_event.is_set() or self._stop.is_set():
                    metadata["cancelled"] = True
                    self._scope.write("STOP")
                    self._sync()
                    break
                if self._clock() >= deadline:
                    error = "MXO timed out waiting for the requested triggered acquisitions."
                    self._scope.write("STOP")
                    self._sync()
                    break
                status = int(self._scope.query("*ESR?"))
                if status & 60:
                    self._check_errors("segmented acquisition")
                    raise RuntimeError(f"MXO segmented acquisition reported event status {status}.")
                if status & 1:
                    break
                cancel_event.wait(self._poll_seconds)
            latest_ns = self._unix_time_ns()
            available = int(self._scope.query("ACQuire:AVAilable?"))
            metadata["available_count"] = available
            if available < 0 or available > count:
                raise RuntimeError(f"MXO returned {available} acquisitions for a request of {count}.")
            if available != count and not metadata["cancelled"] and error is None:
                error = f"MXO retained {available} of {count} requested acquisitions; acquisition memory may be too small."
            self._scope.write("ACQuire:HISTory:STATe ON")
            for index in range(1 - available, 1):
                self._scope.write(f"ACQuire:HISTory:CURRent {index}")
                self._sync()
                frame, frame_headers = {}, {}
                stamp = float(self._scope.query("ACQuire:HISTory:TSRelative?"))
                if (not math.isfinite(stamp) or stamp > 0 or
                        (relative and stamp <= relative[-1]) or latest_ns + stamp * 1e9 < 0):
                    raise ValueError("MXO history timestamps are invalid or out of order.")
                date = self._scope.query("ACQuire:HISTory:ISODate?").strip().strip('"')
                for channel in signals:
                    header = self._scope.query(f"CHANnel{channel}:DATA:HEADer?").strip()
                    times = self._time_axis(header)
                    if axis is None:
                        axis = times
                    elif not np.array_equal(axis, times):
                        raise ValueError("MXO channel/time axes changed during the segmented capture.")
                    values = np.asarray(self._scope.query_binary_values(
                        f"CHANnel{channel}:DATA?", datatype="d", is_big_endian=False,
                        container=np.array), dtype=np.float64)
                    if values.shape != axis.shape or not np.isfinite(values).all():
                        raise ValueError(f"MXO channel {channel} returned an invalid waveform.")
                    frame[channel], frame_headers[str(channel)] = values, header
                # A partially downloaded multichannel frame is not represented
                # as a complete shot. Earlier complete frames remain available.
                for channel in signals:
                    signals[channel].append(frame[channel])
                relative.append(stamp)
                dates.append(date)
                headers.append(frame_headers)
            self._check_errors("waveform transfer")
            result = batch()
            if error:
                raise WaveformCaptureError(error, result)
            return result
        except WaveformCaptureError:
            raise
        except Exception as exc:
            try:
                self._scope.write("STOP")
            except Exception:
                pass
            raise WaveformCaptureError(f"MXO capture failed: {exc}", batch()) from exc

    @staticmethod
    def _time_axis(header):
        fields = header.split(",")
        if len(fields) != 4:
            raise ValueError(f"Invalid MXO waveform header: {header!r}.")
        start, stop = float(fields[0]), float(fields[1])
        points, values_per_sample = int(fields[2]), int(fields[3])
        if values_per_sample != 1:
            raise ValueError("MXO returned an envelope/peak-detect waveform instead of individual samples.")
        if points < 2 or not math.isfinite(start) or not math.isfinite(stop) or stop <= start:
            raise ValueError("MXO waveform header has invalid sample timing.")
        # XStop is the LAST sample, not the exclusive end of the capture window.
        return np.linspace(start, stop, points, dtype=np.float64)

    def stop(self):
        # Only the capture worker performs VISA I/O; stop remains thread-safe.
        self._stop.set()

    def close(self):
        self._stop.set()
        error = None
        if self._scope is not None:
            try:
                self._scope.write("STOP")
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
