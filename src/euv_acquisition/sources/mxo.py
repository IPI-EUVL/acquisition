"""Finite MXO 4 history captures and explicitly counted waveform averages.

SCPI commands follow R&S MXO 4 User Manual 1335.5337.02-20,
sections 18.7, 18.9, 18.10, 18.12.3 and 18.13 (waveform export).
https://scdn.rohde-schwarz.com/ur/pws/dl_downloads/pdm/cl_manuals/user_manual/1335_5337_01/MXO4_UserManual_en_20.pdf
"""
from __future__ import annotations

import importlib
import logging
import math
import re
import threading
import time

import numpy as np

from euv_acquisition.waveforms import WaveformBatch, WaveformCaptureError, validate_count

logger = logging.getLogger(__name__)


def _resource_manager():
    return importlib.import_module("pyvisa").ResourceManager()


class MxoWaveformSource:
    def __init__(self, config, *, resource_name, resource_manager_factory=_resource_manager,
                 clock=time.monotonic, unix_time_ns=time.time_ns, poll_seconds=0.02,
                 timeout_milliseconds=5000, log=None):
        if not isinstance(resource_name, str) or not resource_name.strip():
            raise ValueError("MXO VISA resource name cannot be empty.")
        if not math.isfinite(poll_seconds) or poll_seconds <= 0:
            raise ValueError("MXO polling interval must be positive and finite.")
        if isinstance(timeout_milliseconds, bool) or not isinstance(timeout_milliseconds, int) or timeout_milliseconds < 1:
            raise ValueError("MXO transport timeout must be a positive integer.")
        if config.sample_count < 1000 or config.sample_count % 2:
            raise ValueError("MXO record length must be an even number of at least 1000 samples.")
        if config.averaging_count > 16777215:
            raise ValueError("MXO averaging count exceeds the instrument limit.")
        self.config = config
        self._resource_name, self._manager_factory = resource_name, resource_manager_factory
        self._clock, self._unix_time_ns = clock, unix_time_ns
        self._poll_seconds, self._timeout_ms = poll_seconds, timeout_milliseconds
        self._manager = self._scope = None
        self._stop = threading.Event()
        self._identity = ""
        self._firmware = ""
        self._user_units_supported = False
        self._channel_metadata = {}
        self._startup_errors = []
        self._log = log

    def _emit(self, message, *, level="INFO", **fields):
        logger.log(getattr(logging, level), message)
        if self._log is not None:
            try:
                self._log(message, level=level, l_type="ACQ", subsystem="EUV Acquisition Service",
                          instrument=self._identity, visa_resource=self._resource_name, **fields)
            except Exception:
                # Logging must not interrupt acquisition or instrument cleanup.
                logger.exception("Could not forward MXO diagnostics to the service logger")

    def _query(self, command):
        try:
            return self._scope.query(command).strip()
        except Exception as exc:
            raise RuntimeError(f"MXO query {command!r} failed on {self._identity or self._resource_name}: "
                               f"{type(exc).__name__}: {exc}") from exc

    def _write(self, command):
        try:
            self._scope.write(command)
        except Exception as exc:
            raise RuntimeError(f"MXO command {command!r} failed on {self._identity or self._resource_name}: "
                               f"{type(exc).__name__}: {exc}") from exc

    def _read_waveform(self, channel):
        command = f"CHANnel{channel}:DATA?"
        termination = self._scope.read_termination
        try:
            try:
                # REAL64 samples may contain LF bytes. USBTMC/VXI-11 message
                # framing and the IEEE block length delimit the binary reply;
                # text termination must not cut a transfer inside a sample.
                self._scope.read_termination = None
                return np.asarray(self._scope.query_binary_values(command, datatype="d", is_big_endian=False,
                                                                  container=np.array, chunk_size=1024 * 1024),
                                  dtype=np.float64)
            finally:
                self._scope.read_termination = termination
        except Exception as exc:
            raise RuntimeError(f"MXO waveform query {command!r} failed on {self._identity}: "
                               f"{type(exc).__name__}: {exc}") from exc

    def open(self):
        if self._scope is not None:
            raise RuntimeError("MXO waveform source is already open.")
        self._stop.clear()
        self._identity = ""
        self._startup_errors = []
        try:
            self._manager = self._manager_factory()
            self._scope = self._manager.open_resource(self._resource_name)
            self._scope.write_termination = "\n"
            self._scope.read_termination = "\n"
            self._scope.timeout = self._timeout_ms
            self._identity = self._query("*IDN?")
            fields = self._identity.upper().split(",")
            if len(fields) < 2 or not fields[1].strip().startswith("MXO4"):
                raise ValueError(f"Expected an MXO 4 oscilloscope; received {self._identity!r}.")
            self._firmware = fields[3].strip() if len(fields) >= 4 else ""
            version = re.match(r"V?(\d+)\.(\d+)(?:\.|\s|$)", self._firmware)
            if version is None:
                raise ValueError(f"Cannot determine MXO firmware capabilities from {self._identity!r}.")
            # The 2.11 command reference includes channel unit overrides;
            # legacy firmware (including 2.9.2.2) rejects these queries.
            self._user_units_supported = tuple(map(int, version.groups())) >= (2, 11)
            self._emit(f"Opening MXO waveform source {self._identity} at {self._resource_name}",
                       event="mxo_opened", firmware=self._firmware)
            # A failed query can leave an error queued after its VISA timeout.
            # Preserve those diagnostics before issuing this run's commands.
            self._startup_errors = self._read_errors("before configuration")
            if self._startup_errors:
                self._emit(f"MXO {self._identity} had errors before configuration: {self._startup_errors}",
                           level="WARNING", event="mxo_prior_errors", errors=self._startup_errors)
            self._configure()
        except BaseException:
            self._close_transport()
            raise

    def _configure(self):
        cfg = self.config
        average = cfg.waveform_mode == "average"
        commands = ["STOP", "ACQuire:HISTory:STATe OFF",
                    f"ACQuire:SEGMented:STATe {'OFF' if average else 'ON'}",
                    f"ACQuire:TYPE {'AVERage' if average else 'SAMPle'}",
                    "HDEFinition:STATe OFF", "TIMebase:ROLL:ENABle OFF",
                    "ACQuire:POINts:MODE MANual", f"ACQuire:POINts {cfg.sample_count}",
                    "ACQuire:SRATe:MODE MANual", f"ACQuire:SRATe {cfg.sample_rate_hz:.17g}",
                    f"TIMebase:RANGe {cfg.window_seconds:.17g}",
                    "TIMebase:REFerence 50",
                    f"TIMebase:HORizontal:POSition {cfg.window_seconds / 2 - cfg.pretrigger_seconds:.17g}",
                    "TRIGger:MODE NORMal", "TRIGger:MEVents:MODE SINGle",
                    "ACQuire:SEGMented:MAX OFF",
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
            self._write(command)
        self._sync()
        self._check_errors("configuration")
        actual_rate = float(self._query("ACQuire:SRReal?"))
        if not math.isclose(actual_rate, cfg.sample_rate_hz, rel_tol=1e-8):
            raise ValueError(f"MXO actual sample rate is {actual_rate:g} Hz; requested {cfg.sample_rate_hz:g} Hz.")
        if int(self._query("ACQuire:POINts?")) != cfg.sample_count:
            raise ValueError("MXO did not accept the requested record length.")
        self._channel_metadata = {str(channel): self._read_channel_metadata(channel) for channel in cfg.channels}
        self._check_errors("channel metadata")

    def _read_channel_metadata(self, channel):
        mode = self._query(f"PROBe{channel}:SETup:ATTenuation:MODE?").upper()
        if mode not in ("AUTO", "MAN", "MANUAL"):
            raise ValueError(f"MXO channel {channel} reported invalid probe attenuation mode {mode!r}.")
        query = "MANual?" if mode in ("MAN", "MANUAL") else "AUTO?"
        attenuation = float(self._query(f"PROBe{channel}:SETup:ATTenuation:{query}"))
        unit = self._query(f"PROBe{channel}:SETup:ATTenuation:UNIT?").strip('"').upper()
        user_unit = False
        if self._user_units_supported:
            user_unit = self._boolean(f"CHANnel{channel}:UDUNit?")
        if user_unit:
            unit = self._query(f"PROBe{channel}:SETup:ADVanced:UNIT?").strip('"').upper()
        if unit != "V":
            raise ValueError(f"MXO channel {channel} exports {unit!r}, but waveform acquisition requires volts.")
        if not math.isfinite(attenuation) or attenuation <= 0:
            raise ValueError(f"MXO channel {channel} reported invalid probe attenuation.")
        return {"probe_attenuation": attenuation, "probe_attenuation_mode": mode,
                "user_unit_override_supported": self._user_units_supported, "user_unit_override": user_unit,
                "units": unit, "external_attenuation": self._query(f"CHANnel{channel}:EATTenuation?"),
                "external_attenuation_scale": self._query(f"CHANnel{channel}:EATScale?"),
                "scale": self._query(f"CHANnel{channel}:SCALe?"),
                "offset": self._query(f"CHANnel{channel}:OFFSet?"),
                "inverted": self._query(f"CHANnel{channel}:INVert?"),
                "coupling": self._query(f"CHANnel{channel}:COUPling?")}

    def _sync(self):
        if self._query("*OPC?") != "1":
            raise RuntimeError("MXO did not acknowledge command completion.")

    def _boolean(self, command):
        reply = self._query(command).upper()
        if reply not in ("0", "1", "OFF", "ON"):
            raise ValueError(f"Invalid MXO boolean reply to {command!r}: {reply!r}.")
        return reply in ("1", "ON")

    def _check_errors(self, operation):
        errors = self._read_errors(operation)
        if errors:
            raise RuntimeError(f"MXO rejected {operation} on {self._identity}: {'; '.join(errors)}.")

    def _read_errors(self, operation):
        errors = []
        for _ in range(32):
            reply = self._query("SYSTem:ERRor?")
            try:
                code = int(reply.split(",", 1)[0])
            except ValueError as exc:
                raise RuntimeError(f"Invalid MXO error reply during {operation}: {reply!r}.") from exc
            if code == 0:
                return errors
            errors.append(reply)
        raise RuntimeError(f"MXO error queue did not clear during {operation}: {'; '.join(errors)}.")

    def capture(self, count, cancel_event):
        validate_count(count)
        average = self.config.waveform_mode == "average"
        if average and count != 1:
            raise ValueError("MXO averaged capture returns one waveform per channel; request count=1.")
        if count > 16777215:
            raise ValueError("MXO acquisition count exceeds the instrument limit.")
        if self._scope is None:
            raise RuntimeError("MXO waveform source is not open.")
        signals = {channel: [] for channel in self.config.channels}
        axis, headers, relative, dates = None, [], [], []
        metadata = {"instrument": self._identity, "visa_resource": self._resource_name, "requested_count": count,
                    "waveform_mode": self.config.waveform_mode,
                    "averaging_count_requested": self.config.averaging_count, "averaging_counts_confirmed": [],
                    "firmware": self._firmware,
                    "errors_before_configuration": list(self._startup_errors),
                    "voltage_reference": "probe_tip", "probe_scaling_applied": True,
                    "timestamp_basis": "host_average_completion" if average else "host_completion_anchored_instrument_relative",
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
            acquisitions = self.config.averaging_count if average else count
            self._write("ACQuire:HISTory:STATe OFF")
            self._write(f"ACQuire:COUNt {acquisitions}")
            self._sync()
            self._check_errors("acquisition count")
            actual_count = int(self._query("ACQuire:COUNt?"))
            segmented = self._boolean("ACQuire:SEGMented:STATe?")
            maximize = self._boolean("ACQuire:SEGMented:MAX?")
            mode = self._query("ACQuire:TYPE?").upper()
            if (actual_count != acquisitions or segmented == average or maximize
                    or mode not in (("AVER", "AVERAGE") if average else ("SAMP", "SAMPLE"))):
                description = "averaged" if average else "finite segmented"
                raise RuntimeError(f"MXO did not accept {description} acquisition: requested {acquisitions}, "
                                   f"read count={actual_count}, mode={mode}, segmented={segmented}, maximize={maximize}.")
            metadata.update(configured_count=actual_count, segmented=segmented)
            self._channel_metadata = {str(channel): self._read_channel_metadata(channel)
                                      for channel in self.config.channels}
            metadata["channel_settings"] = self._channel_metadata
            self._check_errors("capture channel metadata")
            if average:
                # Clear previous waveform/statistics results before arming a new
                # bias point. A stopped partial average must never reuse them.
                self._write("DISPlay:CLR")
                self._sync()
                if int(self._query("ACQuire:AVERage?")) != 0:
                    raise RuntimeError("MXO did not clear the previous averaging count before acquisition.")
                self._check_errors("average reset")
            self._query("*ESR?")
            self._emit(f"MXO {self._identity} arming {acquisitions} {'averaged' if average else 'segmented'} acquisitions, "
                       f"trigger={self.config.trigger_channel}, timeout={self.config.timeout_seconds:g} s",
                       event="mxo_arming", configured_count=actual_count, segmented=segmented,
                       trigger=self.config.trigger_channel, timeout_seconds=self.config.timeout_seconds)
            self._write("SINGle;*OPC")
            deadline = self._clock() + self.config.timeout_seconds
            while True:
                if cancel_event.is_set() or self._stop.is_set():
                    metadata["cancelled"] = True
                    self._write("STOP")
                    self._sync()
                    break
                if self._clock() >= deadline:
                    error = "MXO timed out waiting for the requested triggered acquisitions."
                    self._write("STOP")
                    self._sync()
                    break
                status = int(self._query("*ESR?"))
                if status & 60:
                    self._check_errors("acquisition")
                    raise RuntimeError(f"MXO acquisition reported event status {status}.")
                if status & 1:
                    break
                cancel_event.wait(self._poll_seconds)
            latest_ns = self._unix_time_ns()
            if average:
                confirmed = int(self._query("ACQuire:AVERage?"))
                if not 0 <= confirmed <= acquisitions:
                    raise ValueError(f"MXO reported invalid averaging count {confirmed} for request {acquisitions}.")
                metadata["averaging_count_observed"] = confirmed
                available = int(confirmed > 0)
                if confirmed != acquisitions and not metadata["cancelled"] and error is None:
                    error = f"MXO average contains {confirmed} of {acquisitions} requested acquisitions."
                self._check_errors("average completion")
            else:
                confirmed = 1
                available = int(self._query("ACQuire:AVAilable?"))
            metadata["available_count"] = available
            self._emit(f"MXO {self._identity} retained {available} of {count} requested acquisitions "
                       f"(cancelled={metadata['cancelled']}, error={error})",
                       event="mxo_acquired", requested_count=count, available_count=available,
                       waveform_mode=self.config.waveform_mode,
                       averaging_count_requested=self.config.averaging_count,
                       averaging_count_observed=confirmed if average else None,
                       cancelled=metadata["cancelled"], error=error)
            if available < 0 or available > count:
                raise RuntimeError(f"MXO returned {available} acquisitions for a request of {count}.")
            if available != count and not metadata["cancelled"] and error is None:
                error = f"MXO retained {available} of {count} requested acquisitions; acquisition memory may be too small."
            if not average:
                self._write("ACQuire:HISTory:STATe ON")
            for index in range(1 - available, 1):
                if not average:
                    self._write(f"ACQuire:HISTory:CURRent {index}")
                    self._sync()
                frame, frame_headers = {}, {}
                stamp = 0.0 if average else float(self._query("ACQuire:HISTory:TSRelative?"))
                if (not math.isfinite(stamp) or stamp > 0 or
                        (relative and stamp <= relative[-1]) or latest_ns + stamp * 1e9 < 0):
                    raise ValueError("MXO history timestamps are invalid or out of order.")
                date = None if average else self._query("ACQuire:HISTory:ISODate?").strip('"')
                for channel in signals:
                    header = self._query(f"CHANnel{channel}:DATA:HEADer?")
                    times = self._time_axis(header)
                    if axis is None:
                        axis = times
                    elif not np.array_equal(axis, times):
                        raise ValueError("MXO channel/time axes changed during the waveform capture.")
                    values = self._read_waveform(channel)
                    if values.shape != axis.shape or not np.isfinite(values).all():
                        raise ValueError(f"MXO channel {channel} returned an invalid waveform.")
                    frame[channel], frame_headers[str(channel)] = values, header
                # A partially downloaded multichannel frame is not represented
                # as a complete shot. Earlier complete frames remain available.
                for channel in signals:
                    signals[channel].append(frame[channel])
                relative.append(stamp)
                if date is not None:
                    dates.append(date)
                headers.append(frame_headers)
                metadata["averaging_counts_confirmed"].append(confirmed)
            self._check_errors("waveform transfer")
            result = batch()
            if error:
                raise WaveformCaptureError(error, result)
            return result
        except WaveformCaptureError:
            raise
        except Exception as exc:
            try:
                self._write("STOP")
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
                self._write("STOP")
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
