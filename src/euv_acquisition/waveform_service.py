"""Finite waveform daemon for scopes and digitizers sharing one control owner."""
from __future__ import annotations

import argparse
from functools import partial
import logging
from pathlib import Path
import signal
import threading

from euv_acquisition.models import CaptureConfig
from euv_acquisition.service import AcquisitionServer, ServiceConfig
from euv_acquisition.session import CaptureEngine, SpoolRepository
from euv_acquisition.snapshot import SnapshotStore
from euv_acquisition.waveforms import SimulatedWaveformSource
from euv_acquisition.visa import VisaWaveformSourceFactory


class _FiniteOnlySource:
    capture_config = CaptureConfig()

    def open(self):
        raise ValueError("This daemon supports finite waveform capture only.")

    def capture(self):
        raise ValueError("This daemon supports finite waveform capture only.")

    def close(self):
        pass


def waveform_factory(backend, *, resource_name=None, selection_path=None, log=None):
    if backend == "simulated":
        return SimulatedWaveformSource
    if backend == "red-pitaya":
        from euv_acquisition.sources.red_pitaya_waveforms import RedPitayaWaveformSource
        return RedPitayaWaveformSource
    if backend == "mxo":
        from euv_acquisition.sources.mxo import MxoWaveformSource
        return VisaWaveformSourceFactory(partial(MxoWaveformSource, log=log),
                                         resource_name=resource_name, selection_path=selection_path)
    if backend == "siglent":
        from euv_acquisition.sources.siglent_waveforms import SiglentWaveformSource
        return VisaWaveformSourceFactory(SiglentWaveformSource, resource_name=resource_name, selection_path=selection_path)
    raise ValueError(f"Unsupported waveform backend {backend!r}.")


def build_server(*, backend, spool, source_id, visa_resource=None, host="127.0.0.1", control_port=11762, artifact_port=11763, logger=None):
    if not source_id or not source_id.strip():
        raise ValueError("A stable source ID is required.")
    factory = waveform_factory(backend, resource_name=visa_resource,
                               selection_path=Path(spool) / "waveform-instrument.json",
                               log=None if logger is None else logger.log)
    engine = CaptureEngine(_FiniteOnlySource(), SnapshotStore(spool), SpoolRepository(spool),
                           source_kind="red_pitaya" if backend == "red-pitaya" else backend, source_id=source_id)
    return AcquisitionServer(engine, ServiceConfig(host=host, control_port=control_port, artifact_port=artifact_port),
                             logger=logger,
                             waveform_source_factory=factory,
                             waveform_instruments=factory if isinstance(factory, VisaWaveformSourceFactory) else None)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("mxo", "siglent", "red-pitaya", "simulated"), required=True)
    parser.add_argument("--spool", required=True)
    parser.add_argument("--source-id", required=True)
    parser.add_argument("--visa-resource", help="Initial VISA scope; may be selected later through the GUI.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--control-port", type=int, default=11762)
    parser.add_argument("--artifact-port", type=int, default=11763)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    server = build_server(**vars(args))
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    server.start()
    try:
        while not stop.wait(.25):
            pass
    finally:
        server.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
