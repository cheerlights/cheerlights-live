"""CheerLights Live: the current CheerLights color as plain JSON over WebSocket, Server-Sent Events, and HTTP.

It holds one MQTT connection to the CheerLights broker, pairs each color name with its HEX value, and sends
every change to every open connection. See docs/architecture.md for the design and docs/protocol.md for clients.

    python cheerlights_live.py            settings from the environment (see Settings)
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from dataclasses import dataclass, field

import aiomqtt
from aiohttp import WSMsgType, web

log = logging.getLogger("cheerlights-live")

# The CheerLights palette, from cheerlights-spec colors.json.
PALETTE = {
    "red": "#ff0000",
    "green": "#008000",
    "blue": "#0000ff",
    "cyan": "#00ffff",
    "white": "#ffffff",
    "oldlace": "#fdf5e6",
    "purple": "#800080",
    "magenta": "#ff00ff",
    "yellow": "#ffff00",
    "orange": "#ffa500",
    "pink": "#ffc0cb",
}
NAME_OF = {hex_: name for name, hex_ in PALETTE.items()}
NAME_TOPIC = "cheerlights"
HEX_TOPIC = "cheerlightsRGB"


@dataclass(frozen=True)
class Settings:
    mqtt_host: str = "127.0.0.1"
    mqtt_port: int = 1883
    listen_host: str = "127.0.0.1"
    listen_port: int = 9002
    max_clients: int = 5000
    max_per_address: int = 20
    ping_seconds: float = 30.0
    sse_comment_seconds: float = 25.0
    sse_queue: int = 10
    pair_wait_seconds: float = 1.0

    @classmethod
    def from_env(cls) -> Settings:
        def get(name, default, kind):
            v = os.environ.get("CHEERLIGHTS_LIVE_" + name.upper())
            return kind(v) if v else default

        d = cls()
        return cls(**{f: get(f, getattr(d, f), type(getattr(d, f))) for f in d.__dataclass_fields__})


class Pairer:
    """Turns the separate name and HEX messages into one consistent color.

    A palette name or HEX value brings its partner with it, so the pair is known at once. A value outside the
    palette waits for its partner (up to pair_wait_seconds, enforced by the caller), then goes out as it is.
    """

    def __init__(self) -> None:
        self.name: str | None = None
        self.hex: str | None = None
        self.pending_since: float | None = None

    def update(self, topic: str, value: str, now: float) -> tuple[str | None, str | None] | None:
        """Return the color to send now, or None while waiting for a partner."""
        value = value.strip().lower()
        if topic == NAME_TOPIC:
            self.name = value
            if value in PALETTE:
                self.hex, self.pending_since = PALETTE[value], None
                return self.name, self.hex
        elif topic == HEX_TOPIC:
            self.hex = value
            if value in NAME_OF:
                self.name, self.pending_since = NAME_OF[value], None
                return self.name, self.hex
        else:
            return None
        if (
            self.name
            and self.hex
            and (PALETTE.get(self.name) == self.hex or self.name not in PALETTE and self.hex not in NAME_OF)
        ):
            self.pending_since = None
            return self.name, self.hex
        self.pending_since = self.pending_since or now
        return None

    def flush(self, now: float, wait: float) -> tuple[str | None, str | None] | None:
        """After waiting long enough, send whatever arrived."""
        if self.pending_since is not None and now - self.pending_since >= wait:
            self.pending_since = None
            return self.name, self.hex
        return None


@dataclass
class Hub:
    settings: Settings
    current: dict | None = None
    sockets: set = field(default_factory=set)
    streams: set = field(default_factory=set)
    per_address: dict = field(default_factory=dict)
    mqtt_connected: bool = False
    started: float = field(default_factory=time.time)
    changes: int = 0

    def message(self) -> str:
        return json.dumps(self.current, separators=(",", ":"))

    def publish(self, name: str | None, hex_: str | None) -> None:
        color = {"color": name, "hex": hex_}
        if color == self.current:
            return
        first = self.current is None
        self.current = color
        if not first:
            self.changes += 1
        log.info("color %s %s (%d WebSocket, %d SSE)", name, hex_, len(self.sockets), len(self.streams))
        text = self.message()
        for ws in list(self.sockets):
            asyncio.ensure_future(_send_ws(ws, text))
        for stream in list(self.streams):
            stream.offer(text)

    def open_count(self) -> int:
        return len(self.sockets) + len(self.streams)


class Stream:
    """One Server-Sent Events client: a short queue, and a flag that ends it when it falls behind or the server stops."""

    def __init__(self, size: int) -> None:
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=size)
        self.closed = asyncio.Event()

    def offer(self, text: str) -> None:
        if self.queue.full():
            self.closed.set()  # a reader this far behind is dropped rather than holding memory
        else:
            self.queue.put_nowait(text)

    async def next(self, timeout: float) -> str | None:
        """The next message, or None after timeout (time for a keepalive); raises StopAsyncIteration once closed."""
        get = asyncio.ensure_future(self.queue.get())
        closed = asyncio.ensure_future(self.closed.wait())
        try:
            done, _ = await asyncio.wait({get, closed}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        finally:
            # also when the handler itself is cancelled (its client went away): leave no task pending
            for task in (get, closed):
                if not task.done():
                    task.cancel()
        if get in done:
            return get.result()
        if closed in done:
            raise StopAsyncIteration
        return None


async def _send_ws(ws: web.WebSocketResponse, text: str) -> None:
    try:
        await ws.send_str(text)
    except (ConnectionError, RuntimeError):
        pass


def client_address(request: web.Request) -> str:
    # Only the Cloudflare Tunnel reaches this service (it listens on localhost), so CF-Connecting-IP is trusted.
    return request.headers.get("CF-Connecting-IP") or request.remote or "unknown"


def cors(resp: web.StreamResponse) -> web.StreamResponse:
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Cache-Control"] = "no-store"
    return resp


class Admission:
    """Counts an open connection against the limits, and releases it when done."""

    def __init__(self, hub: Hub, address: str) -> None:
        self.hub, self.address, self.refusal = hub, address, None
        s = hub.settings
        if hub.open_count() >= s.max_clients:
            self.refusal = (503, "too many connections, try again later")
        elif hub.per_address.get(address, 0) >= s.max_per_address:
            self.refusal = (429, "too many connections from one address")

    def __enter__(self):
        if not self.refusal:
            self.hub.per_address[self.address] = self.hub.per_address.get(self.address, 0) + 1
        return self

    def __exit__(self, *exc):
        if not self.refusal:
            n = self.hub.per_address.get(self.address, 1) - 1
            if n:
                self.hub.per_address[self.address] = n
            else:
                self.hub.per_address.pop(self.address, None)


async def root(request: web.Request) -> web.StreamResponse:
    hub: Hub = request.app["hub"]
    upgrade = request.headers.get("Upgrade", "").lower() == "websocket"
    wants_stream = "text/event-stream" in request.headers.get("Accept", "")
    if not upgrade and not wants_stream:
        return current_json(hub)
    with Admission(hub, client_address(request)) as admitted:
        if admitted.refusal:
            status, text = admitted.refusal
            return cors(web.json_response({"error": text}, status=status))
        return await (websocket(request, hub) if upgrade else sse(request, hub))


def current_json(hub: Hub) -> web.Response:
    if hub.current is None:
        return cors(web.json_response({"error": "no color yet; the service is starting"}, status=503))
    return cors(web.Response(text=hub.message(), content_type="application/json"))


async def websocket(request: web.Request, hub: Hub) -> web.WebSocketResponse:
    ws = web.WebSocketResponse(heartbeat=hub.settings.ping_seconds, max_msg_size=1024)
    await ws.prepare(request)
    hub.sockets.add(ws)
    try:
        if hub.current is not None:
            await ws.send_str(hub.message())
        async for msg in ws:  # the feed is one-way: text from the client is ignored
            if msg.type == WSMsgType.ERROR:
                break
    finally:
        hub.sockets.discard(ws)
    return ws


async def sse(request: web.Request, hub: Hub) -> web.StreamResponse:
    resp = cors(web.StreamResponse(headers={"Content-Type": "text/event-stream", "X-Accel-Buffering": "no"}))
    await resp.prepare(request)
    stream = Stream(hub.settings.sse_queue)
    hub.streams.add(stream)
    try:
        await resp.write(b"retry: 5000\n\n")
        if hub.current is not None:
            await resp.write(f"data: {hub.message()}\n\n".encode())
        while True:
            text = await stream.next(hub.settings.sse_comment_seconds)
            await resp.write(f"data: {text}\n\n".encode() if text is not None else b": keepalive\n\n")
    except (StopAsyncIteration, ConnectionError, RuntimeError, asyncio.CancelledError):
        pass
    finally:
        hub.streams.discard(stream)
    return resp


async def healthz(request: web.Request) -> web.Response:
    hub: Hub = request.app["hub"]
    ok = hub.mqtt_connected and hub.current is not None
    return cors(
        web.json_response(
            {
                "ok": ok,
                "broker_connected": hub.mqtt_connected,
                "color": hub.current,
                "websocket_clients": len(hub.sockets),
                "sse_clients": len(hub.streams),
                "changes_since_start": hub.changes,
                "up_seconds": round(time.time() - hub.started),
            },
            status=200 if ok else 503,
        )
    )


async def options(request: web.Request) -> web.Response:
    resp = cors(web.Response(status=204))
    resp.headers["Access-Control-Allow-Methods"] = "GET, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Accept"
    return resp


async def follow_broker(hub: Hub) -> None:
    """One MQTT connection for every viewer, run on the event loop itself (aiomqtt), and kept up for good.

    paho's own network thread waits with select(), which cannot watch a socket numbered 1024 or higher; with
    thousands of viewers open, a reconnect could land there and never complete. On the event loop the broker's
    socket is watched with epoll like every other connection, so there is no such limit.
    """
    s = hub.settings
    pairer = Pairer()
    loop = asyncio.get_running_loop()
    delay = 1.0

    def flush() -> None:
        pair = pairer.flush(time.monotonic(), s.pair_wait_seconds)
        if pair:
            hub.publish(*pair)

    while True:
        try:
            async with aiomqtt.Client(
                s.mqtt_host, s.mqtt_port, identifier=f"cheerlights-live-{os.getpid()}", keepalive=30
            ) as client:
                await client.subscribe([(NAME_TOPIC, 0), (HEX_TOPIC, 0)])
                hub.mqtt_connected, delay = True, 1.0
                log.info("connected to the broker at %s:%d", s.mqtt_host, s.mqtt_port)
                async for message in client.messages:
                    value = bytes(message.payload).decode("utf-8", "replace")
                    pair = pairer.update(str(message.topic), value, time.monotonic())
                    if pair:
                        hub.publish(*pair)
                    elif pairer.pending_since is not None:
                        loop.call_later(s.pair_wait_seconds + 0.05, flush)
        except aiomqtt.MqttError as e:
            if hub.mqtt_connected:
                log.warning("lost the broker (%s); keeping the last color and reconnecting", e)
            hub.mqtt_connected = False
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)


def make_app(hub: Hub) -> web.Application:
    app = web.Application()
    app["hub"] = hub
    app.router.add_get("/", root)
    app.router.add_route("OPTIONS", "/", options)
    app.router.add_get("/healthz", healthz)
    return app


async def close_all(app: web.Application) -> None:
    """On shutdown, tell WebSocket clients the server is going away (1001), so they reconnect."""
    hub: Hub = app["hub"]
    for ws in list(hub.sockets):
        await ws.close(code=1001, message=b"restarting")
    for stream in list(hub.streams):
        stream.closed.set()


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    settings = Settings.from_env()
    hub = Hub(settings)
    loop = asyncio.get_running_loop()
    broker = asyncio.ensure_future(follow_broker(hub))
    app = make_app(hub)
    app.on_shutdown.append(close_all)
    # handler_cancellation ends a handler as soon as its client goes away, so a closed Server-Sent Events stream frees
    # its slot at once instead of at its next keepalive write (up to sse_comment_seconds later).
    runner = web.AppRunner(app, access_log=None, handler_cancellation=True)
    await runner.setup()
    await web.TCPSite(runner, settings.listen_host, settings.listen_port).start()
    log.info("serving on %s:%d", settings.listen_host, settings.listen_port)

    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows, for local runs
            pass

    async def report():
        while True:
            await asyncio.sleep(300)
            log.info(
                "open: %d WebSocket, %d SSE; broker %s",
                len(hub.sockets),
                len(hub.streams),
                "connected" if hub.mqtt_connected else "NOT connected",
            )

    reporter = asyncio.ensure_future(report())
    try:
        await stop.wait()
    finally:
        reporter.cancel()
        await runner.cleanup()
        broker.cancel()


if __name__ == "__main__":
    if os.name == "nt":  # local runs on Windows: aiomqtt needs the selector event loop
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
