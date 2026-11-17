import socket
import threading
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

import euv_acquisition.service as service_module
from euv_acquisition.models import NativePulseAnalysis, PulseQuality, PulseReport
from euv_acquisition.protocol import (
    PROTOCOL_VERSION, heartbeat_message, receive_frame, response_message,
    send_frame, validate_command_message,
)
from euv_acquisition.service import AcquisitionClient


def report(session_id, sequence):
    return PulseReport(session_id, sequence, sequence + 1, sequence + 1,
                       NativePulseAnalysis(0.0, 1e-9, 0.0, 0.1, 0.1, PulseQuality.OK, "test")).to_dict()


def send_report(peer, value):
    send_frame(peer, {"protocol_version": PROTOCOL_VERSION, "type": "pulse_report", "report": value})


def wait_for_reader(client, peer):
    # This frame follows all test input on the same stream, so seeing it proves
    # the real socket reader has processed preceding input without sleeps.
    send_frame(peer, {"protocol_version": PROTOCOL_VERSION, "type": "capture_stopped", "reason": "barrier"})
    assert client.get_stop_reason(timeout=2) == "barrier"


@pytest.fixture
def connected_client():
    reader, peer = socket.socketpair()
    peer.settimeout(2)
    client = AcquisitionClient(("unused", 0), ("unused", 0))
    client._connection = reader
    client._reader = threading.Thread(target=client._read_loop, daemon=True)
    client._reader.start()
    try:
        yield client, peer
    finally:
        client.close()
        peer.close()


def start(client, peer, payload, *, first_sequence=None):
    observed = []
    errors = []

    def respond():
        try:
            request_id, command, request = validate_command_message(receive_frame(peer))
            assert command == "start_capture"
            session_id = UUID(request["session_id"])
            observed.append(session_id)
            if first_sequence is not None:
                send_report(peer, report(session_id, first_sequence))
            send_frame(peer, response_message(request_id, ok=True, result={"session_id": str(session_id)}))
        except Exception as exc:
            errors.append(exc)

    responder = threading.Thread(target=respond, daemon=True)
    responder.start()
    result = client.command("start_capture", payload)
    responder.join(2)
    assert not responder.is_alive() and not errors
    assert result["session_id"] == str(observed[0])
    return observed[0]


@pytest.mark.parametrize("explicit_session", [True, False, None])
def test_receipt_activity_precedes_start_ack_and_does_not_require_processing(connected_client, monkeypatch, explicit_session):
    client, peer = connected_client
    clock = [100.0]
    monkeypatch.setattr(service_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    payload = {"session_id": str(uuid4())} if explicit_session else {}
    if explicit_session is None:
        payload["session_id"] = None
    original = dict(payload)
    session_id = start(client, peer, payload, first_sequence=0)
    assert payload == original
    assert client._reports.qsize() == 1
    assert client.get_report_activity(session_id).sequence == 0
    assert client.get_report_activity(session_id).received_at_monotonic == 100.0

    clock[0] = 100.4  # A slow importer has not consumed either report.
    send_report(peer, report(session_id, 1))
    wait_for_reader(client, peer)
    activity = client.get_report_activity(session_id)
    assert activity.sequence == 1 and activity.received_at_monotonic == 100.4
    assert client._reports.qsize() == 2
    assert client.get_report(timeout=0)["sequence"] == 0
    assert client.get_report_activity(session_id) == activity  # Consumption isn't arrival.


def test_duplicate_foreign_malformed_and_heartbeat_frames_do_not_extend_freshness(connected_client, monkeypatch):
    client, peer = connected_client
    clock = [20.0]
    monkeypatch.setattr(service_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    session_id = start(client, peer, {}, first_sequence=5)
    original = client.get_report_activity(session_id)
    clock[0] = 21.0
    send_report(peer, report(session_id, 5))
    send_report(peer, report(session_id, 4))
    send_report(peer, report(uuid4(), 1000))
    malformed = report(session_id, 1000)
    malformed.pop("analysis")
    send_report(peer, malformed)
    send_frame(peer, heartbeat_message())
    send_frame(peer, response_message(uuid4(), ok=True, result={"capture_active": True}))
    wait_for_reader(client, peer)
    assert client.get_report_activity(session_id) == original
    assert client.get_report_activity(uuid4()) is None
    assert clock[0] - original.received_at_monotonic > 0.25
    assert client._reports.qsize() == 5  # Bad reports still reach normal consumer validation.


def test_new_session_and_close_clear_previous_receipt_evidence(connected_client):
    client, peer = connected_client
    previous = start(client, peer, {}, first_sequence=10)
    current = start(client, peer, {})
    assert client.get_report_activity(previous) is None
    assert client.get_report_activity(current) is None
    send_report(peer, report(previous, 11))
    wait_for_reader(client, peer)
    assert client.get_report_activity(current) is None
    send_report(peer, report(current, 0))
    wait_for_reader(client, peer)
    assert client.get_report_activity(current).sequence == 0
    client.close()
    assert client.get_report_activity(current) is None
