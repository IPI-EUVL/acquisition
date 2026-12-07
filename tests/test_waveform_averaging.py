from dataclasses import replace
from uuid import uuid4
import json
import threading

import numpy as np
import pytest

from euv_acquisition.finite_capture import FiniteCaptureManager
from euv_acquisition.sources.red_pitaya_waveforms import RedPitayaWaveformSource
from euv_acquisition.sources.siglent_waveforms import SiglentWaveformSource
from euv_acquisition.waveforms import SimulatedWaveformSource, WaveformCaptureConfig, validate_averaging_metadata
from euv_acquisition.waveform_store import read_waveforms
from test_finite_waveforms import config, wait_done


def averaged(**changes):
    return config(**(dict(waveform_mode="average", averaging_count=4) | changes))


def simulate(cfg, count=1, event=None, **kwargs):
    source = SimulatedWaveformSource(cfg, **kwargs)
    source.open()
    try:
        return source.capture(count, event or threading.Event())
    finally:
        source.close()


def test_simulated_average_is_the_mean_of_individual_pulses_per_channel():
    individual = simulate(config(), count=4)
    average = simulate(averaged())
    assert average.count == 1
    for channel in individual.channels:
        np.testing.assert_allclose(average.channels[channel][0], individual.channels[channel].mean(axis=0), atol=2e-9)
    assert validate_averaging_metadata(average, averaged(), require_complete=True) == [4]


def test_simulated_partial_average_preserves_count_on_cancellation():
    class CancelAfterTwo(threading.Event):
        waits = 0
        def wait(self, _timeout=None):
            self.waits += 1
            if self.waits == 2:
                self.set()
            return self.is_set()
    batch = simulate(averaged(), event=CancelAfterTwo(), shot_interval_seconds=.001)
    assert batch.count == 1 and batch.metadata["cancelled"]
    assert validate_averaging_metadata(batch, averaged()) == [2]
    with pytest.raises(ValueError, match="Incomplete waveform average"):
        validate_averaging_metadata(batch, averaged(), require_complete=True)
    cancelled = threading.Event()
    cancelled.set()
    empty = simulate(averaged(), event=cancelled)
    assert empty.count == 0 and empty.metadata["averaging_counts_confirmed"] == []


@pytest.mark.parametrize("changes", [dict(waveform_mode="averaged"), dict(waveform_mode=None),
    dict(waveform_mode="individual", averaging_count=2), dict(averaging_count=0), dict(averaging_count=-1),
    dict(averaging_count=1.5), dict(averaging_count=True)])
def test_invalid_averaging_configuration_rejected(changes):
    with pytest.raises(ValueError):
        averaged(**changes)


def test_legacy_configuration_uses_individual_defaults_and_roundtrips_average():
    legacy = config().to_dict()
    legacy.pop("waveform_mode")
    legacy.pop("averaging_count")
    assert WaveformCaptureConfig.from_dict(legacy) == config()
    assert WaveformCaptureConfig.from_dict(averaged().to_dict()) == averaged()


@pytest.mark.parametrize("metadata", [
    {}, {"waveform_mode": "individual"},
    {"averaging_counts_confirmed": []}, {"averaging_counts_confirmed": [0]},
    {"averaging_counts_confirmed": [5]}, {"averaging_counts_confirmed": [True]},
    {"averaging_counts_confirmed": [1.5]}, {"averaging_counts_confirmed": [1, 4]},
    {"averaging_count_requested": 1}, {"averaging_count_requested": 4.0},
])
def test_invalid_average_provenance_rejected(metadata):
    batch = simulate(averaged())
    if metadata:
        metadata = batch.metadata | metadata
    with pytest.raises(ValueError, match="confirmed averaging counts"):
        validate_averaging_metadata(replace(batch, metadata=metadata), averaged())


def test_individual_data_allows_legacy_metadata_but_never_averaged_data():
    batch = simulate(config())
    assert validate_averaging_metadata(replace(batch, metadata={}), config()) == [1]
    with pytest.raises(ValueError, match="returned averaged"):
        validate_averaging_metadata(simulate(averaged()), config())


@pytest.mark.parametrize("metadata", [
    {"averaging_count_requested": 4}, {"averaging_count_requested": True},
    {"averaging_counts_confirmed": [4]}, {"averaging_counts_confirmed": []},
    {"averaging_counts_confirmed": [True]}, {"averaging_counts_confirmed": [1.0]},
])
def test_individual_mode_does_not_hide_contradictory_counts(metadata):
    batch = simulate(config())
    with pytest.raises(ValueError, match="inconsistent averaging counts"):
        validate_averaging_metadata(replace(batch, metadata=metadata), config())


def test_unsupported_backends_reject_average_before_instrument_io():
    opened = []
    with pytest.raises(ValueError, match="individual waveforms only"):
        SiglentWaveformSource(averaged(), resource_name="TCPIP::siglent::INSTR",
                              resource_manager_factory=lambda: opened.append(True))
    with pytest.raises(ValueError, match="individual waveforms only"):
        RedPitayaWaveformSource(averaged(), rp_api=object())
    assert not opened


@pytest.mark.parametrize("malformed", [False, True])
def test_manager_never_accepts_unconfirmed_average_as_success(tmp_path, malformed):
    class Incomplete(SimulatedWaveformSource):
        def capture(self, count, cancel_event):
            batch = super().capture(count, cancel_event)
            return replace(batch, metadata=batch.metadata | {
                "averaging_counts_confirmed": [] if malformed else [2]})
    manager = FiniteCaptureManager(tmp_path, Incomplete, source_kind="simulated", source_id="average")
    identity = uuid4()
    manager.start(identity, averaged().to_dict(), 1)
    status = wait_done(manager, identity)
    assert status["state"] == "failed"
    if malformed:
        assert status["manifest"] is None
        assert "confirmed averaging counts" in status["error"]
    else:
        assert "Incomplete waveform average" in status["error"]
        manifest, path = manager.artifact(identity)
        assert read_waveforms(path, manifest=manifest).metadata["averaging_counts_confirmed"] == [2]


def test_journal_from_before_averaging_keeps_start_idempotent(tmp_path):
    manager = FiniteCaptureManager(tmp_path, SimulatedWaveformSource, source_kind="simulated", source_id="test")
    identity = uuid4()
    manager.start(identity, config().to_dict(), 1)
    wait_done(manager, identity)
    journal = manager.root / f"{identity}.json"
    old = json.loads(journal.read_text())
    old["configuration"].pop("waveform_mode")
    old["configuration"].pop("averaging_count")
    journal.write_text(json.dumps(old))
    restarted = FiniteCaptureManager(tmp_path, SimulatedWaveformSource, source_kind="simulated", source_id="test")
    assert restarted.start(identity, config().to_dict(), 1)["state"] == "completed"
    with pytest.raises(ValueError, match="different settings"):
        restarted.start(identity, averaged().to_dict(), 1)
