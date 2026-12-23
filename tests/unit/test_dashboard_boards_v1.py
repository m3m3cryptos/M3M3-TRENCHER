from __future__ import annotations

import http.client
import json
import threading

import pytest

from m3m3.campaign.local_settings_v1 import LocalSettingsStoreV1
from m3m3.dashboard.boards_v1 import BoardStoreV1, BoardsErrorV1, validate_boards_v1
from m3m3.dashboard.fixture_v1 import FixtureReadModelV1
from m3m3.dashboard.server import SETTINGS_TOKEN_HEADER, create_handler

SOL = "So11111111111111111111111111111111111111112"


def _board(**overrides):
    widget = {"id": "w-kpi", "type": "kpi", "span": 3, "height": None, "config": {"metric": "pending"}}
    return {"boards": [{"id": "campaign", "name": "Campaign", "widgets": [widget], **overrides}]}


def test_valid_board_fills_defaults_and_keeps_order(tmp_path):
    document = BoardStoreV1(tmp_path).save({"boards": [{
        "id": "main", "name": " Main ", "widgets": [
            {"id": "w-logs", "type": "logs", "span": 6, "height": 360, "config": {"service": "manager"}},
            {"id": "w-token", "type": "token", "span": 4, "config": {"address": SOL, "run_id": "run-1", "title": "SOL"}},
            {"id": "w-tokens", "type": "tokens", "config": {"chain": "SOLANA", "limit": 5}},
        ],
    }]})
    widgets = document["boards"][0]["widgets"]
    assert document["boards"][0]["name"] == "Main"
    assert [widget["id"] for widget in widgets] == ["w-logs", "w-token", "w-tokens"]
    assert widgets[0]["config"] == {"service": "manager", "lines": 120, "level": "ALL"}
    assert widgets[1]["config"] == {"address": SOL, "run_id": "run-1", "title": "SOL"}
    assert widgets[2]["span"] == 4 and widgets[2]["config"]["decision"] == "ALL"
    assert BoardStoreV1(tmp_path).load()["boards"] == document["boards"]


@pytest.mark.parametrize("mutate", [
    lambda doc: doc["boards"][0]["widgets"][0].update(type="price_chart"),
    lambda doc: doc["boards"][0]["widgets"][0]["config"].update(metric="profit"),
    lambda doc: doc["boards"][0]["widgets"][0]["config"].update(sql="DROP TABLE"),
    lambda doc: doc["boards"][0]["widgets"][0].update(span=13),
    lambda doc: doc["boards"][0]["widgets"][0].update(height=50),
    lambda doc: doc["boards"][0]["widgets"][0]["config"].update(run_id="../etc"),
    lambda doc: doc["boards"][0].update(id="Bad Id"),
    lambda doc: doc["boards"][0].update(name=""),
    lambda doc: doc["boards"].append(dict(doc["boards"][0])),
    lambda doc: doc["boards"][0]["widgets"].append(dict(doc["boards"][0]["widgets"][0])),
])
def test_invalid_boards_are_rejected_without_writing(tmp_path, mutate):
    document = _board()
    mutate(document)
    store = BoardStoreV1(tmp_path)
    with pytest.raises(BoardsErrorV1):
        store.save(document)
    assert not store.path.exists()


def test_logs_service_and_token_address_formats_are_strict():
    with pytest.raises(BoardsErrorV1):
        validate_boards_v1(_board(widgets=[{"id": "w", "type": "logs", "config": {"service": "../manager"}}]))
    with pytest.raises(BoardsErrorV1):
        validate_boards_v1(_board(widgets=[{"id": "w", "type": "token", "config": {"address": "not-an-address"}}]))


def _call(server, method, path, body=None, headers=None):
    connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
    connection.request(method, path, body=None if body is None else json.dumps(body).encode(), headers={"Content-Type": "application/json", **(headers or {})})
    response = connection.getresponse(); data = response.read(); connection.close()
    return response.status, json.loads(data)


def test_boards_endpoint_requires_the_settings_token(tmp_path):
    from http.server import ThreadingHTTPServer
    server = ThreadingHTTPServer(("127.0.0.1", 0), create_handler(
        FixtureReadModelV1(), settings_store=LocalSettingsStoreV1(tmp_path), settings_token="tok",
    ))
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    try:
        status, payload = _call(server, "GET", "/api/v1/boards")
        assert status == 200 and payload["boards"] == [] and "kpi" in payload["widget_types"]
        assert _call(server, "POST", "/api/v1/boards", _board())[0] == 403
        status, payload = _call(server, "POST", "/api/v1/boards", _board(), {SETTINGS_TOKEN_HEADER: "tok"})
        assert status == 200 and payload["boards"][0]["id"] == "campaign"
        bad = _board(); bad["boards"][0]["widgets"][0]["type"] = "orders"
        status, payload = _call(server, "POST", "/api/v1/boards", bad, {SETTINGS_TOKEN_HEADER: "tok"})
        assert status == 422 and "unknown widget type" in payload["message"]
        assert _call(server, "GET", "/api/v1/boards")[1]["boards"][0]["widgets"][0]["config"]["metric"] == "pending"
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=2)
