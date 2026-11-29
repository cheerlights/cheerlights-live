"""Tests for CheerLights Live, run without a broker: the pairing rule, and the three ways to read the feed."""

import asyncio
import json

import cheerlights_live as live
import pytest
from aiohttp import WSMsgType

# ---------- pairing ----------


def test_palette_name_brings_its_hex():
    p = live.Pairer()
    assert p.update("cheerlights", "Cyan ", 0) == ("cyan", "#00ffff")


def test_palette_hex_brings_its_name():
    p = live.Pairer()
    assert p.update("cheerlightsRGB", "#FF00FF", 0) == ("magenta", "#ff00ff")


def test_change_arrives_as_one_pair_in_either_order():
    p = live.Pairer()
    p.update("cheerlights", "red", 0)
    p.update("cheerlightsRGB", "#ff0000", 0)
    # a change: the name and HEX arrive as two messages, and each one already gives the whole pair
    assert p.update("cheerlightsRGB", "#ffa500", 1) == ("orange", "#ffa500")
    assert p.update("cheerlights", "orange", 1) == ("orange", "#ffa500")
    assert p.update("cheerlights", "purple", 2) == ("purple", "#800080")
    assert p.update("cheerlightsRGB", "#800080", 2) == ("purple", "#800080")


def test_unknown_name_waits_for_its_hex():
    p = live.Pairer()
    assert p.update("cheerlights", "teal", 0) is None
    assert p.update("cheerlightsRGB", "#008080", 0.2) == ("teal", "#008080")


def test_unknown_name_goes_out_alone_after_the_wait():
    p = live.Pairer()
    assert p.update("cheerlights", "teal", 0) is None
    assert p.flush(0.5, 1.0) is None
    assert p.flush(1.0, 1.0) == ("teal", None)
    assert p.flush(2.0, 1.0) is None  # only once


def test_other_topics_are_ignored():
    assert live.Pairer().update("color", "red", 0) is None


# ---------- the service ----------


def settings(**kw):
    base = dict(max_clients=50, max_per_address=3, ping_seconds=30, sse_comment_seconds=0.2, sse_queue=3)
    base.update(kw)
    return live.Settings(**base)


@pytest.fixture
def hub():
    return live.Hub(settings())


@pytest.fixture
async def client(aiohttp_client, hub):
    return await aiohttp_client(live.make_app(hub))


async def test_get_before_any_color_says_starting(client):
    r = await client.get("/")
    assert r.status == 503
    assert "starting" in (await r.json())["error"]


async def test_get_returns_the_current_color_with_cors(client, hub):
    hub.publish("cyan", "#00ffff")
    r = await client.get("/")
    assert r.status == 200
    assert await r.json() == {"color": "cyan", "hex": "#00ffff"}
    assert r.headers["Access-Control-Allow-Origin"] == "*"
    assert r.headers["Cache-Control"] == "no-store"
    assert r.headers["Content-Type"].startswith("application/json")


async def test_websocket_gets_current_then_each_change_once(client, hub):
    hub.publish("cyan", "#00ffff")
    ws = await client.ws_connect("/")
    first = await ws.receive(timeout=2)
    assert json.loads(first.data) == {"color": "cyan", "hex": "#00ffff"}
    hub.publish("cyan", "#00ffff")  # not a change: nothing goes out
    hub.publish("red", "#ff0000")
    second = await ws.receive(timeout=2)
    assert json.loads(second.data) == {"color": "red", "hex": "#ff0000"}
    await ws.send_str("hello")  # ignored, the connection stays open
    hub.publish("blue", "#0000ff")
    third = await ws.receive(timeout=2)
    assert json.loads(third.data)["color"] == "blue"
    await ws.close()
    await asyncio.sleep(0.05)
    assert not hub.sockets


async def test_websocket_message_over_1kb_closes_it(client, hub):
    hub.publish("cyan", "#00ffff")
    ws = await client.ws_connect("/")
    await ws.receive(timeout=2)
    await ws.send_str("x" * 2000)
    msg = await ws.receive(timeout=2)
    assert msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.ERROR)


async def read_events(resp, count, timeout=3):
    """Read Server-Sent Events lines until count data events have arrived."""
    events, comments, buf = [], 0, b""

    async def run():
        nonlocal buf, comments
        while len(events) < count:
            chunk = await resp.content.readany()
            if not chunk:
                return
            buf += chunk
            while b"\n\n" in buf:
                block, buf = buf.split(b"\n\n", 1)
                for line in block.decode().splitlines():
                    if line.startswith("data: "):
                        events.append(json.loads(line[6:]))
                    elif line.startswith(":"):
                        comments += 1

    await asyncio.wait_for(run(), timeout)
    return events, comments


async def test_sse_gets_retry_current_changes_and_keepalives(client, hub):
    hub.publish("cyan", "#00ffff")
    resp = await client.get("/", headers={"Accept": "text/event-stream"})
    assert resp.status == 200
    assert resp.headers["Content-Type"] == "text/event-stream"
    first = await resp.content.readuntil(b"\n\n")
    assert first == b"retry: 5000\n\n"
    events, _ = await read_events(resp, 1)
    assert events == [{"color": "cyan", "hex": "#00ffff"}]
    await asyncio.sleep(0.5)  # longer than sse_comment_seconds: keepalive comments arrive
    hub.publish("pink", "#ffc0cb")
    events, comments = await read_events(resp, 1)
    assert events == [{"color": "pink", "hex": "#ffc0cb"}]
    assert comments >= 1
    resp.close()


async def test_slow_sse_reader_is_dropped():
    stream = live.Stream(2)
    stream.offer("a")
    stream.offer("b")
    assert not stream.closed.is_set()
    stream.offer("c")  # the reader is two behind already: it is dropped, not queued without end
    assert stream.closed.is_set()
    assert await stream.next(1) == "a"  # what was queued still drains first
    assert await stream.next(1) == "b"
    with pytest.raises(StopAsyncIteration):
        await stream.next(1)


async def test_stream_times_out_for_a_keepalive():
    stream = live.Stream(2)
    assert await stream.next(0.05) is None


async def test_per_address_limit(client, hub):
    hub.publish("cyan", "#00ffff")
    headers = {"CF-Connecting-IP": "203.0.113.7"}
    sockets = [await client.ws_connect("/", headers=headers) for _ in range(3)]
    r = await client.get("/", headers={**headers, "Accept": "text/event-stream"})
    assert r.status == 429
    other = await client.ws_connect("/", headers={"CF-Connecting-IP": "203.0.113.8"})
    await other.close()
    for ws in sockets:
        await ws.close()
    await asyncio.sleep(0.05)
    assert hub.per_address == {}


async def test_total_limit(aiohttp_client):
    hub = live.Hub(settings(max_clients=2, max_per_address=10))
    client = await aiohttp_client(live.make_app(hub))
    hub.publish("cyan", "#00ffff")
    a = await client.ws_connect("/", headers={"CF-Connecting-IP": "198.51.100.1"})
    b = await client.ws_connect("/", headers={"CF-Connecting-IP": "198.51.100.2"})
    r = await client.get("/", headers={"CF-Connecting-IP": "198.51.100.3", "Accept": "text/event-stream"})
    assert r.status == 503
    await a.close()
    await b.close()


async def test_healthz(client, hub):
    r = await client.get("/healthz")
    assert r.status == 503 and (await r.json())["ok"] is False
    hub.mqtt_connected = True
    hub.publish("cyan", "#00ffff")
    body = await (await client.get("/healthz")).json()
    assert body["ok"] is True and body["color"] == {"color": "cyan", "hex": "#00ffff"}


async def test_options_preflight(client):
    r = await client.options("/")
    assert r.status == 204
    assert r.headers["Access-Control-Allow-Origin"] == "*"


async def test_shutdown_tells_websockets_to_reconnect(client, hub):
    hub.publish("cyan", "#00ffff")
    ws = await client.ws_connect("/")
    await ws.receive(timeout=2)
    await live.close_all(client.server.app)
    msg = await ws.receive(timeout=2)
    assert msg.type == WSMsgType.CLOSE and msg.data == 1001


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("CHEERLIGHTS_LIVE_LISTEN_PORT", "9100")
    monkeypatch.setenv("CHEERLIGHTS_LIVE_MQTT_HOST", "broker.example")
    s = live.Settings.from_env()
    assert s.listen_port == 9100 and s.mqtt_host == "broker.example" and s.max_clients == 5000
