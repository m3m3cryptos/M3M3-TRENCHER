import sys

from m3m3.ingestion.gmgn.client import GMGNClient


def test_transport_returns_parsed_payload():
    response = GMGNClient(sys.executable, timeout_seconds=7).run([
        "-c", "import json, sys; print(json.dumps(dict(data=dict(address=sys.argv[1]))))", "TOKEN",
    ])
    assert response.payload["data"]["address"] == "TOKEN"


def test_nonzero_exit_is_preserved_for_caller_policy():
    response = GMGNClient(sys.executable).run([
        "-c", "import sys; print('rate limited', file=sys.stderr); sys.exit(2)",
    ])
    assert response.returncode == 2
    assert response.stderr.strip() == "rate limited"
