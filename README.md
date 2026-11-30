# CheerLights Live

The current [CheerLights](https://cheerlights.com) color, and every change as it happens, as plain JSON over WebSocket, Server-Sent Events, or HTTP.

![The CheerLights Live demo page: the whole screen in the current color, cyan, with its name in the CheerLights Pixel font](docs/images/demo.png)

[![CI](https://github.com/cheerlights/cheerlights-live/actions/workflows/ci.yml/badge.svg)](https://github.com/cheerlights/cheerlights-live/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

CheerLights is a global network of lights that all show the same color, changed by anyone on the CheerLights Discord or Bluesky.
This feed lets a web page, a script, or a device follow that color with the WebSocket or `EventSource` already built into browsers and Node.js, with no MQTT library.
It runs at `wss.cheerlights.com`, read-only and open to everyone.

See it live: [cheerlights.github.io/cheerlights-live](https://cheerlights.github.io/cheerlights-live/).

## Quick start

Paste this into any web page.
It turns the page the CheerLights color and follows every change:

```html
<script>
  function follow() {
    const feed = new WebSocket("wss://wss.cheerlights.com");
    feed.onmessage = (e) => (document.body.style.background = JSON.parse(e.data).hex);
    feed.onclose = () => setTimeout(follow, 5000);
  }
  follow();
</script>
```

Or ask once from a terminal:

```bash
curl https://wss.cheerlights.com
```

```json
{"color":"cyan","hex":"#00ffff"}
```

That response is from 2026-11-29.
On a WebSocket or Server-Sent Events connection, the first message is the current color, and a new one arrives each time it changes.

## Ways to read it

- WebSocket: `wss://wss.cheerlights.com`, the current color at once, then each change.
- Server-Sent Events: `new EventSource("https://wss.cheerlights.com")`, the same messages, and the browser reconnects by itself.
- HTTP: `GET https://wss.cheerlights.com` for the color once.
- A widget for any page: `<iframe src="https://cheerlights.github.io/cheerlights-live/widget.html" width="320" height="160" style="border:0" title="The live CheerLights color"></iframe>`.
  Add `?intro=show` to the address for a "Right now, CheerLights is" line above the name, or `?name=hide` for the color alone.
- Node.js 22 with no packages: [`examples/node.mjs`](examples/node.mjs).
- Python with no packages: [`examples/follow.py`](examples/follow.py).

Devices and MQTT clients keep using the broker it is built on: `mqtt.cheerlights.com` port 1883, or `wss://wss.cheerlights.com/mqtt`.

## What it does

- Pairs each color name with its HEX value before sending, so a client never sees a new name with an old value.
- Sends a message only when the color changes, and the current color first on every new connection.
- Serves every viewer from one connection to the CheerLights broker.
- Keeps serving the last color if the broker goes away, and reconnects to it by itself.
- Allows any origin, so a page on any site can read it, and is never cached.

## Measured

On 2026-11-29, in Docker on a desktop PC (Ubuntu 22.04, Python 3.10, a local Mosquitto), with 2,000 WebSocket and 500 Server-Sent Events clients open on one service:

- One color change reached all 2,500 clients with a median of 192 ms in one run and 221 ms in the other; the last client received it within 318 ms.
- The service used 84 to 86 MB of memory.
- With the broker stopped while 100 more clients joined, then started again, the service reconnected and the next change reached all 2,500.

The load test is [`server/load_test.py`](server/load_test.py).
On the CheerLights broker itself (a 1 GB AWS t2.micro) the service uses about 23 MB with no clients.

## Limits

- 20 open connections from one address (HTTP 429 past that), and 5,000 in all (HTTP 503 past that).
- One-way: the feed ignores anything a client sends, and closes a connection that sends more than 1 KB at once.
- A change made while a client was disconnected is not replayed; on reconnecting, it gets the current color.
- Setting the color is not part of the feed: use the [CheerLights Discord](https://cheerlights.com/discord) or Bluesky.

## Documentation

- [The feed](docs/protocol.md): the message, the three ways to read it, reconnecting, limits, and health.
- [Architecture](docs/architecture.md): the options considered for each part and why each was chosen.

## Development

The service is one Python module, [`server/cheerlights_live.py`](server/cheerlights_live.py), on aiohttp and aiomqtt.

```bash
uv run pytest -q                            # pairing, the three ways to read, limits, health
uv run python server/check_with_broker.py   # end to end against Mosquitto in Docker
```

[`deploy/install.sh`](deploy/install.sh) installs it as a systemd service next to an MQTT broker; put a TLS proxy or tunnel in front of `127.0.0.1:9002`.

## License

[MIT](LICENSE)
