import hashlib
import io
from types import SimpleNamespace
from uuid import uuid4

import pytest

from euv_acquisition.protocol import receive_frame, send_frame
from euv_acquisition.service import AcquisitionClient
from euv_acquisition.waveform_store import WaveformManifest


def test_slow_waveform_transfer_sends_heartbeats_and_reports_all_received_bytes(tmp_path, monkeypatch):
    import euv_acquisition.service as service
    import euv_acquisition.waveform_transfer as transfer

    clock = [0.0]
    payload = b"abcdefgh" * 3
    capture_id = uuid4()
    manifest = WaveformManifest(capture_id, f"wave_{capture_id}.h5", len(payload),
                                hashlib.sha256(payload).hexdigest(), 1)
    header = []
    send_frame(SimpleNamespace(sendall=header.append),
               {"protocol_version": 1, "type": "artifact", "manifest": manifest.to_dict()})

    class ArtifactConnection:
        def __init__(self):
            self.incoming = io.BytesIO(header[0] + payload)
        def __enter__(self):
            return self
        def __exit__(self, *_):
            pass
        def sendall(self, value):
            pass
        def recv(self, count):
            if self.incoming.tell() >= len(header[0]):
                clock[0] += 2.0
            return self.incoming.read(count)

    heartbeats, progress = [], []
    connection = ArtifactConnection()
    client = AcquisitionClient(("test", 1), ("test", 2), timeout_seconds=3)
    client._connection = SimpleNamespace(sendall=lambda value: heartbeats.append((clock[0], value)))
    monkeypatch.setattr(service, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(service.socket, "create_connection", lambda *_a, **_kw: connection)
    monkeypatch.setattr(transfer, "ARTIFACT_CHUNK_BYTES", 8)
    result = client.fetch_waveform(capture_id, tmp_path,
                                  progress=lambda received, total: progress.append((received, total)))

    assert result == manifest
    assert (tmp_path / manifest.filename).read_bytes() == payload
    assert progress == [(8, 24), (16, 24), (24, 24)]
    assert [timestamp for timestamp, _ in heartbeats] == [2.0, 4.0, 6.0]
    for _, message in heartbeats:
        incoming = io.BytesIO(message)
        assert receive_frame(SimpleNamespace(recv=incoming.read))["type"] == "heartbeat"


def test_progress_failure_does_not_publish_a_partial_artifact(tmp_path, monkeypatch):
    import euv_acquisition.waveform_transfer as transfer

    capture_id = uuid4()
    payload = b"12345678"
    manifest = WaveformManifest(capture_id, f"wave_{capture_id}.h5", len(payload),
                                hashlib.sha256(payload).hexdigest(), 1)
    monkeypatch.setattr(transfer, "receive_frame", lambda _: {
        "protocol_version": 1, "type": "artifact", "manifest": manifest.to_dict()})
    monkeypatch.setattr(transfer, "ARTIFACT_CHUNK_BYTES", 4)
    incoming = io.BytesIO(payload)
    def disconnected(_received, _total):
        raise ConnectionError("Control heartbeat connection lost")
    with pytest.raises(ConnectionError, match="heartbeat"):
        transfer.receive_waveform_artifact(SimpleNamespace(recv=incoming.read), tmp_path, progress=disconnected)
    assert list(tmp_path.iterdir()) == []
