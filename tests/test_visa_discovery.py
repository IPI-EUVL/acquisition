from types import SimpleNamespace
from uuid import uuid4

import pytest

from euv_acquisition.service import AcquisitionClient
from euv_acquisition.siglent_service import _build_server, _parse_args
from euv_acquisition.visa import VisaWaveformSourceFactory, discover_visa_resources
from euv_acquisition.waveform_service import build_server
from euv_acquisition.waveforms import WaveformCaptureConfig


class ResourceManager:
    def __init__(self, resources=("USB::2::INSTR", "TCPIP::scope::INSTR", "USB::2::INSTR")):
        self.resources = resources
        self.queries = []
        self.closed = False

    def list_resources(self, query):
        self.queries.append(query)
        return self.resources

    def open_resource(self, *_a, **_kw):
        pytest.fail("Discovery must not open an instrument")

    def close(self):
        self.closed = True


def test_visa_discovery_lists_instrument_names_without_opening_them():
    manager = ResourceManager()
    assert discover_visa_resources(lambda: manager) == ("TCPIP::scope::INSTR", "USB::2::INSTR")
    assert manager.queries == ["?*::INSTR"]
    assert manager.closed


def test_visa_discovery_closes_manager_when_enumeration_fails():
    manager = ResourceManager()
    def failed(_query):
        raise RuntimeError("VISA backend is unavailable")
    manager.list_resources = failed
    with pytest.raises(RuntimeError, match="unavailable"):
        discover_visa_resources(lambda: manager)
    assert manager.closed


def test_selected_scope_survives_restart_without_opening_the_instrument(tmp_path):
    opened = []
    def factory(config, *, resource_name):
        opened.append((config, resource_name))
        return object()
    path = tmp_path / "waveform-instrument.json"
    selection = VisaWaveformSourceFactory(factory, selection_path=path)
    with pytest.raises(ValueError, match="No VISA instrument"):
        selection(object())
    selection.select(" USB::2::INSTR ")
    assert opened == []
    restarted = VisaWaveformSourceFactory(factory, selection_path=path)
    config = object()
    restarted(config)
    assert opened == [(config, "USB::2::INSTR")]


def test_restart_cannot_redirect_retained_capture_cleanup_to_another_scope(tmp_path):
    path = tmp_path / "waveform-instrument.json"
    VisaWaveformSourceFactory(object, resource_name="USB::2::INSTR", selection_path=path)
    retained = tmp_path / "finite-waveforms"
    retained.mkdir()
    (retained / f"{uuid4()}.json").write_text("{}")
    with pytest.raises(ValueError, match="Retained waveforms"):
        VisaWaveformSourceFactory(object, resource_name="USB::3::INSTR", selection_path=path)
    assert VisaWaveformSourceFactory(object, selection_path=path).selected_resource == "USB::2::INSTR"


@pytest.mark.parametrize("resource", [None, "", "   ", 1, "USB::2::INSTR\n"])
def test_invalid_selection_does_not_replace_previous_resource(resource):
    selection = VisaWaveformSourceFactory(object, resource_name="USB::2::INSTR")
    with pytest.raises(ValueError, match="resource"):
        selection.select(resource)
    assert selection.selected_resource == "USB::2::INSTR"


def test_standalone_scope_can_start_unselected_and_discover_over_existing_transport(tmp_path):
    server = build_server(backend="mxo", spool=tmp_path, source_id="scope", control_port=0, artifact_port=0)
    managers = []
    def manager_factory():
        manager = ResourceManager()
        managers.append(manager)
        return manager
    server._waveform_instruments._manager_factory = manager_factory
    server.start()
    client = AcquisitionClient(server.control_address, server.artifact_address)
    client.connect()
    try:
        assert client.command("status")["capabilities"]["visa_discovery"] is True
        with pytest.raises(RuntimeError, match="No VISA instrument"):
            client.command("waveform_start", {"capture_id": str(uuid4()), "count": 1,
                           "config": WaveformCaptureConfig(channels=(1,), sample_rate_hz=1e6,
                               window_seconds=.001, pretrigger_seconds=0, trigger_channel=4,
                               trigger_level_volts=1).to_dict()})
        assert not server._waveforms.retained
        found = client.command("waveform_instruments")
        assert found == {"resources": ["TCPIP::scope::INSTR", "USB::2::INSTR"],
                         "selected_resource": None, "selection_supported": True, "host": found["host"]}
        assert found["host"] and all(manager.closed for manager in managers)
        selected = client.command("waveform_select_instrument", {"resource": "USB::2::INSTR"})
        assert selected["selected_resource"] == "USB::2::INSTR"
        assert len(managers) == 1  # Selecting performs no VISA I/O.
    finally:
        client.close()
        server.close()
    restarted = build_server(backend="mxo", spool=tmp_path, source_id="scope")
    assert restarted._waveform_instruments.selected_resource == "USB::2::INSTR"


@pytest.mark.parametrize("command,payload", [("waveform_instruments", {}),
    ("waveform_select_instrument", {"resource": "USB::2::INSTR"})])
@pytest.mark.parametrize("busy", ["continuous", "finite", "unconfirmed"])
def test_discovery_and_selection_reject_active_or_unconfirmed_cleanup(tmp_path, command, payload, busy):
    server = build_server(backend="mxo", spool=tmp_path, source_id="scope")
    server.pipeline = SimpleNamespace(cleanup_complete=busy != "continuous")
    server._waveforms = SimpleNamespace(active=busy == "finite", retained=busy == "unconfirmed",
        status=lambda: {"captures": [{"cleanup_confirmed": False}] if busy == "unconfirmed" else []})
    server._waveform_instruments._manager_factory = lambda: pytest.fail("Busy scope must not create a VISA manager")
    with pytest.raises(RuntimeError, match="cleanup"):
        server._handle_command(command, payload)


@pytest.mark.parametrize("retained", ["continuous", "finite"])
def test_selection_rejects_retained_artifacts_but_readonly_discovery_is_allowed(tmp_path, retained, monkeypatch):
    server = build_server(backend="mxo", spool=tmp_path, source_id="scope", visa_resource="USB::2::INSTR")
    server._waveforms = SimpleNamespace(active=False, retained=retained == "finite",
        status=lambda: {"captures": [{"cleanup_confirmed": True}] if retained == "finite" else []})
    monkeypatch.setattr(server.engine.spool, "load", lambda: object() if retained == "continuous" else None)
    manager = ResourceManager()
    server._waveform_instruments._manager_factory = lambda: manager
    with pytest.raises(RuntimeError, match="Retained acquisition artifacts"):
        server._handle_command("waveform_select_instrument", {"resource": "USB::3::INSTR"})
    assert server._handle_command("waveform_instruments", {})["selected_resource"] == "USB::2::INSTR"
    assert manager.closed


def test_continuous_siglent_service_keeps_both_capture_paths_on_its_configured_scope(tmp_path):
    args = _parse_args(["--spool", str(tmp_path), "--visa-resource", "TCPIP::scope::INSTR", "--source-id", "scope"])
    server = _build_server(args)
    manager = ResourceManager()
    server._waveform_instruments._manager_factory = lambda: manager
    result = server._handle_command("waveform_instruments", {})
    assert result["selection_supported"] is False
    assert result["selected_resource"] == "TCPIP::scope::INSTR"
    with pytest.raises(ValueError, match="fixed VISA instrument"):
        server._handle_command("waveform_select_instrument", {"resource": "USB::2::INSTR"})
    assert server._handle_command("waveform_select_instrument", {"resource": "TCPIP::scope::INSTR"}) == result
    assert server._waveforms._factory is server._waveform_instruments


def test_non_visa_service_does_not_advertise_discovery(tmp_path):
    server = build_server(backend="simulated", spool=tmp_path, source_id="simulator")
    assert "visa_discovery" not in server._status_value()["capabilities"]
    with pytest.raises(ValueError, match="does not support VISA"):
        server._handle_command("waveform_instruments", {})
