from datetime import datetime, timezone
from decimal import Decimal
from http.client import HTTPResponse
from io import BytesIO
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from m3m3.market_watch import coingecko_v1
from m3m3.market_watch.admitted_v1 import AdmittedWatchRateLimitedV1, WatchedTokenV1
from m3m3.market_watch.coingecko_v1 import CoinGeckoDemoPriceProviderV1, main


SOL = WatchedTokenV1("solana", "mainnet", "So11111111111111111111111111111111111111112")
SOL_OTHER = WatchedTokenV1("solana", "mainnet", "11111111111111111111111111111111")
RH = WatchedTokenV1("robinhood", "mainnet", "0x" + "a" * 40)
STAMP = 1_790_000_000
KEY = "CG-fixture"


class Response:
    def __init__(self, body, status=200, retry_after=None):
        self.body = body
        self.status = status
        self.retry_after = retry_after

    def getheader(self, name):
        assert name == "Retry-After"
        return self.retry_after

    def read(self, size):
        return self.body[:size]

    def close(self):
        pass


class Connection:
    def __init__(self, response):
        self.response = response
        self.requests = []

    def request(self, method, route, *, headers):
        self.requests.append((method, route, headers))

    def getresponse(self):
        return self.response

    def close(self):
        pass


def provider(response):
    connection = Connection(response)

    def connect(host, *, timeout):
        assert host == "api.coingecko.com"
        assert timeout == 8.0
        return connection

    return CoinGeckoDemoPriceProviderV1(KEY, connection_factory=connect), connection


def payload(prices, timestamps=None, *, request_id="a"):
    attrs = {"token_prices": prices}
    if timestamps is not None:
        attrs["last_trade_timestamp"] = timestamps
    return json.dumps({"data": {"id": request_id, "type": "simple_token_price", "attributes": attrs}}).encode()


@pytest.mark.parametrize("token", (SOL, RH))
def test_quote_uses_exact_address_and_source_timestamp(token):
    client, connection = provider(Response(payload({token.address: "1.200"}, {token.address: str(STAMP)})))
    quote, = client.fetch_prices(tokens=(token,))
    assert quote.token == token
    assert quote.price_usd == Decimal("1.200")
    assert datetime.fromisoformat(quote.source_observed_at_utc).timestamp() == STAMP
    method, route, headers = connection.requests[0]
    assert method == "GET"
    assert route == (
        f"/api/v3/onchain/simple/networks/{token.chain}/token_price/{token.address}"
        "?include_last_trade_timestamp=true&include_inactive_source=true"
    )
    assert headers["x-cg-demo-api-key"] == KEY
    assert KEY not in route
    connection.response = Response(payload({token.address: "1.200"}, {token.address: str(STAMP)}, request_id="b"))
    assert client.fetch_prices(tokens=(token,)) == (quote,)


def test_missing_conflicting_and_invalid_source_fields():
    client, connection = provider(Response(payload({SOL.address: "1.20"})))
    assert client.fetch_prices(tokens=(SOL,)) == ()
    connection.response = Response(payload(
        {SOL.address: "NaN", SOL_OTHER.address: "1", RH.address: "2"},
        {SOL.address: str(STAMP), SOL_OTHER.address: False, RH.address: str(STAMP)},
    ))
    assert client.fetch_prices(tokens=(SOL, SOL_OTHER)) == ()
    assert connection.requests[-1][1].split("?")[0].endswith(f"{SOL.address},{SOL_OTHER.address}")
    connection.response = Response(
        b'{"data":{"type":"simple_token_price","attributes":{"token_prices":{"a":"1","a":"2"}}}}',
    )
    with pytest.raises(OSError, match="INVALID_RESPONSE"):
        client.fetch_prices(tokens=(SOL,))


def test_provider_errors_are_bounded_and_keep_retry_delay():
    client, connection = provider(Response(b"", status=429, retry_after="73"))
    with pytest.raises(AdmittedWatchRateLimitedV1) as limited:
        client.fetch_prices(tokens=(RH,))
    assert limited.value.retry_after_seconds == 73
    connection.response = Response(b"", status=302)
    with pytest.raises(OSError, match="COINGECKO_DEMO_HTTP_302"):
        client.fetch_prices(tokens=(SOL,))
    assert len(connection.requests) == 2
    connection.response = Response(b" " * (257 * 1024))
    with pytest.raises(OSError, match="RESPONSE_TOO_LARGE"):
        client.fetch_prices(tokens=(SOL,))
    for invalid in ((), (SOL, RH), (SOL, SOL)):
        with pytest.raises(ValueError, match="1 to 30"):
            client.fetch_prices(tokens=invalid)
    assert len(connection.requests) == 3


@pytest.mark.parametrize("chunked", [False, True], ids=["content-length", "chunked"])
def test_incomplete_price_body_is_a_transient_request_failure(chunked):
    body = payload({SOL.address: "1.20"}, {SOL.address: str(STAMP)})
    declared = len(body) + 10
    if chunked:
        wire = f"Transfer-Encoding: chunked\r\n\r\n{declared:x}\r\n".encode() + body
    else:
        wire = f"Content-Length: {declared}\r\n\r\n".encode() + body
    sock = Mock()
    sock.makefile.return_value = BytesIO(b"HTTP/1.1 200 OK\r\n" + wire)
    response = HTTPResponse(sock)
    response.begin()
    client, _ = provider(response)
    with pytest.raises(OSError, match="COINGECKO_DEMO_REQUEST_FAILED"):
        client.fetch_prices(tokens=(SOL,))


@pytest.mark.parametrize("error", [TypeError, KeyError, AttributeError])
def test_price_decoder_programming_errors_propagate(monkeypatch, error):
    client, _ = provider(Response(b"{}"))
    monkeypatch.setattr(coingecko_v1, "json", SimpleNamespace(loads=Mock(side_effect=error)))
    with pytest.raises(error):
        client.fetch_prices(tokens=(SOL,))


def test_probe_requires_fresh_quotes_in_both_chains(monkeypatch, capsys):
    monkeypatch.setenv("COINGECKO_DEMO_API_KEY", KEY)
    now = int(datetime.now(timezone.utc).timestamp())

    # Use the real decoder while keeping the probe hermetic.
    monkeypatch.setattr(CoinGeckoDemoPriceProviderV1, "fetch_prices", lambda self, *, tokens: _quotes(tokens, now))
    assert main(["--solana", SOL.address, "--robinhood", RH.address]) == 0
    stdout = capsys.readouterr().out
    result = json.loads(stdout)
    assert KEY not in stdout
    assert result["solana"]["within_60_seconds"] == 1
    assert result["robinhood"]["within_60_seconds"] == 0
    assert result["robinhood"]["within_120_seconds"] == 1


def _quotes(tokens, now):
    from m3m3.market_watch.coingecko_v1 import _decode_prices

    token, = tokens
    stamp = now - (30 if token == SOL else 90)
    return _decode_prices(payload({token.address: "1"}, {token.address: stamp}), tokens)
