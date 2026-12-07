"""Local acquisition service owned and supervised by a subsystem process.

The child owns all instrument libraries and connections. Completed artifacts and
capture intent remain in the supplied spool across worker replacement. Starting
a replacement never resumes a capture or acknowledges retained data.
"""
from __future__ import annotations

import math
import multiprocessing
import os
from pathlib import Path
import json
import socket
import threading
import time


class _StopFlag:
    """A single shared byte cannot retain an abandoned multiprocessing lock."""
    def __init__(self, value):
        self.value = value

    def set(self):
        self.value.value = 1

    def wait(self, seconds):
        deadline = time.monotonic() + seconds
        while not self.value.value:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(.05, remaining))
        return True


class _WorkerLogger:
    def __init__(self, address):
        self.address = address
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.setblocking(False)

    def log(self, message, *, level="INFO", **fields):
        # A missing or slow parent logger must never block device cleanup.
        fields.pop("l_type", None)
        fields.pop("subsystem", None)
        fields["worker_pid"] = os.getpid()
        payload = json.dumps((str(message), level, fields), default=str).encode()
        if len(payload) > 60_000:
            payload = json.dumps((str(message)[:4000], level, {"event": fields.get("event"),
                                  "details_omitted": "Worker log record exceeded forwarding limit."})).encode()
        try:
            self.socket.sendto(payload, self.address)
        except OSError:
            pass

    def close(self):
        self.socket.close()


def _lock_spool(spool):
    root = Path(spool)
    root.mkdir(parents=True, exist_ok=True)
    handle = (root / "managed-worker.lock").open("a+b")
    try:
        if os.name == "nt":
            import msvcrt
            handle.seek(0, os.SEEK_END)
            if not handle.tell():
                handle.write(b"\0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        handle.close()
        raise RuntimeError("Another managed acquisition worker owns this spool.") from exc
    return handle


def _serve_worker(options, stop, ready, messages, shutdown_seconds):
    from euv_acquisition.waveform_service import build_server

    finished = threading.Event()
    parent = multiprocessing.parent_process()

    def watch_parent():
        while not finished.wait(.25):
            if parent is not None and not parent.is_alive():
                stop.set()
                # Also bound cleanup when a VISA/native call cannot return.
                if not finished.wait(shutdown_seconds):
                    os._exit(70)
                return

    threading.Thread(target=watch_parent, name="acquisition-parent-watchdog", daemon=True).start()
    server, spool_lock = None, None
    logger = _WorkerLogger(messages)
    try:
        spool_lock = _lock_spool(options["spool"])
        server = build_server(**options, logger=logger)
        server.start()
        ready.send({"state": "running", "control_address": server.control_address,
                    "artifact_address": server.artifact_address})
        while not stop.wait(.1):
            pass
    except BaseException as exc:
        try:
            ready.send({"state": "failed", "error": f"{type(exc).__name__}: {exc}"})
        except (OSError, EOFError):
            pass
    finally:
        try:
            if server is not None:
                server.close()
        finally:
            if spool_lock is not None:
                spool_lock.close()
            finished.set()
            ready.close()
            logger.close()


class ManagedWaveformWorker:
    """A single explicitly started local worker; failed workers never restart.

    Call ``status`` periodically to observe failure and forward child log records.
    After ``close``, create a new instance to reconnect to the same durable spool.
    ``log`` is an optional ``log(message, level=..., **fields)`` callback, invoked
    only from the parent thread calling this object.
    """
    def __init__(self, *, backend, spool, source_id, visa_resource=None,
                 startup_timeout_seconds=15.0, shutdown_timeout_seconds=10.0, log=None):
        if backend not in ("mxo", "siglent", "simulated"):
            raise ValueError("Managed local acquisition supports mxo, siglent, or simulated backends.")
        if not isinstance(source_id, str) or not source_id.strip():
            raise ValueError("A stable source ID is required.")
        for value in (startup_timeout_seconds, shutdown_timeout_seconds):
            if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value) or value <= 0:
                raise ValueError("Worker startup and shutdown timeouts must be finite and positive.")
        self.backend, self.spool, self.source_id = backend, str(Path(spool).resolve()), source_id
        self.visa_resource = visa_resource
        self.startup_timeout_seconds = float(startup_timeout_seconds)
        self.shutdown_timeout_seconds = float(shutdown_timeout_seconds)
        self._log = log
        self._context = multiprocessing.get_context("spawn")
        self._process = self._stop = self._ready = self._messages = None
        self._state, self._error, self._pid = "created", None, None
        self.control_address = self.artifact_address = None

    def _drain(self):
        if self._ready is not None:
            try:
                while self._ready.poll():
                    value = self._ready.recv()
                    if value["state"] == "failed":
                        self._state, self._error = "failed", value["error"]
                    elif self._state == "starting":
                        self._state = "running"
                        self.control_address = tuple(value["control_address"])
                        self.artifact_address = tuple(value["artifact_address"])
            except (OSError, EOFError):
                pass
        if self._messages is not None:
            for _ in range(128):
                try:
                    payload = self._messages.recv(65_535)
                except OSError:
                    break
                try:
                    message, level, fields = json.loads(payload)
                except (ValueError, TypeError):
                    continue
                if self._log is not None:
                    try:
                        self._log(message, level=level, **fields)
                    except Exception:
                        pass

    def status(self):
        self._drain()
        if self._process is not None and self._state in ("starting", "running") and not self._process.is_alive():
            self._state = "failed"
            self._error = self._error or f"Acquisition worker exited unexpectedly (exit code {self._process.exitcode}); capture recovery may be required."
        return {"state": self._state, "pid": self._pid, "error": self._error,
                "control_address": self.control_address, "artifact_address": self.artifact_address}

    def start(self):
        if self._state != "created":
            raise RuntimeError("Create a new acquisition worker after stopping or failure.")
        self._state = "starting"
        self._stop = _StopFlag(self._context.RawValue("b", 0))
        self._ready, sender = self._context.Pipe(duplex=False)
        self._messages = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._messages.bind(("127.0.0.1", 0))
        self._messages.setblocking(False)
        options = {"backend": self.backend, "spool": self.spool, "source_id": self.source_id,
                   "visa_resource": self.visa_resource, "host": "127.0.0.1", "control_port": 0, "artifact_port": 0}
        self._process = self._context.Process(target=_serve_worker,
            args=(options, self._stop, sender, self._messages.getsockname(), self.shutdown_timeout_seconds),
            name=f"acquisition-{self.backend}")
        try:
            self._process.start()
            self._pid = self._process.pid
        except Exception as exc:
            self._state, self._error = "failed", f"Could not launch acquisition worker: {exc}"
            self._process = None
            self.close()
            raise RuntimeError(self._error) from exc
        finally:
            sender.close()
        deadline = time.monotonic() + self.startup_timeout_seconds
        while time.monotonic() < deadline:
            state = self.status()["state"]
            if state == "running":
                return self.control_address, self.artifact_address
            if state == "failed":
                break
            self._ready.poll(min(.05, max(0, deadline - time.monotonic())))
        if self._state != "failed":
            self._state, self._error = "failed", "Acquisition worker startup timed out."
        self.close()
        raise RuntimeError(self._error)

    def close(self):
        self.status()
        if self._stop is not None:
            self._stop.set()
        if self._process is not None:
            deadline = time.monotonic() + self.shutdown_timeout_seconds
            while self._process.is_alive() and time.monotonic() < deadline:
                self._drain()
                self._process.join(timeout=min(.05, max(0, deadline - time.monotonic())))
            if self._process.is_alive():
                self._state = "failed"
                self._error = self._error or "Acquisition worker cleanup timed out; terminated worker. Retained captures require recovery."
                self._process.terminate()
                self._process.join(timeout=2.0)
            if self._process.is_alive():
                self._process.kill()
                self._process.join(timeout=2.0)
            if self._process.is_alive():
                raise RuntimeError("Acquisition worker could not be stopped; do not start a replacement.")
            self._drain()
            self._process.close()
            self._process = None
        if self._ready is not None:
            self._ready.close()
            self._ready = None
        if self._messages is not None:
            self._messages.close()
            self._messages = None
        if self._state != "failed":
            self._state = "stopped"
