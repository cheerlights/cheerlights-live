# Architecture

How CheerLights Live is built, the options weighed for each part, and why each choice was made (2026-11-29).

## The job

Give any web page, script, or device the current CheerLights color the moment it changes, over a connection that works from a page served over HTTPS, with no library to install.

Before this, a live color in a browser meant MQTT over a secure WebSocket (`wss://wss.cheerlights.com/mqtt`), which needs an MQTT library to show one color.
MQTT.js 5.16.1 is 341 KB, or 90 KB compressed (measured 2026-11-29).
A browser already has `WebSocket` and `EventSource` built in; what was missing was a feed that speaks plain JSON over them.

## Decisions

### 1. Plain JSON from a small service, not MQTT in the browser

| Option | Verdict | Why |
|---|---|---|
| **A small service that reads the broker and sends JSON** | **Chosen** | A few lines of code on a page, no library, and the same feed works from Node, Python, Swift, or a microcontroller with a WebSocket client. |
| A small hand-written MQTT reader in every page | No | About 80 lines of protocol code that every copy of the snippet would carry and never update. |
| MQTT.js in the page | No | 90 KB on every page for one color. |
| Polling ThingSpeak's `last.json` | No | A page would ask every few seconds instead of hearing the change, and the broker already has it first. |

MQTT over WebSocket stays at `wss://wss.cheerlights.com/mqtt` for MQTT clients; this service is for everything else.

### 2. One address, three ways to read it

`wss.cheerlights.com` answers on `/` in the way the client asks:

| The client sends | It gets |
|---|---|
| A WebSocket upgrade (`new WebSocket("wss://wss.cheerlights.com")`) | The current color at once, then each change, as JSON text messages. |
| `Accept: text/event-stream` (`new EventSource("https://wss.cheerlights.com")`) | The same JSON as Server-Sent Events. The browser reconnects by itself. |
| A plain `GET` | The current color as one JSON object, for a script that checks now and then. |

One address is easier to remember and document than three.
WebSocket is what people ask for by name.
Server-Sent Events are the simplest for a page that only listens, because `EventSource` reconnects without any code.
A plain `GET` costs nothing to add.

### 3. The message

```json
{"color": "cyan", "hex": "#00ffff"}
```

- `color` is the palette name as the broker carries it (`cheerlights` topic), `hex` the value from `cheerlightsRGB`, lower case.
- The service pairs the two before it sends anything, from the palette in `cheerlights-spec` (`colors.json`), so a client never sees a new name with an old HEX value.
  A name outside the palette waits up to one second for its HEX value, then goes out with what arrived.
- A message goes out only when the color changes; the first message on a connection is the current color.
- Fields may be added later; clients should ignore fields they do not know.

### 4. One broker connection, many viewers

The service holds one MQTT connection to Mosquitto on the same machine and fans each change out to every viewer.
With MQTT over WebSocket, each viewer is its own Mosquitto client; with this service, a thousand viewers are one Mosquitto client, and the service carries the connections.

### 5. Python with aiohttp, on the broker

| Option | Verdict | Why |
|---|---|---|
| **Python 3.10 (the broker's), aiohttp 3 and aiomqtt 2, in a virtual environment with hash-pinned packages** | **Chosen** | The Bluesky bridge on the same machine is Python, so one language there; aiohttp serves WebSocket, Server-Sent Events, and plain HTTP from one handler. |
| Go, one static binary | Not now | Lighter per connection and no runtime to update, but a second language and toolchain on the broker for a service this small. Worth it if viewers reach the tens of thousands. |
| A Cloudflare Worker with a Durable Object holding the broker connection | No | An open outbound connection keeps the object awake and billed the whole time. |
| The `websockets` library | No | Serves WebSocket well, but not Server-Sent Events. |

The broker connection runs on the event loop (aiomqtt, which drives paho-mqtt from asyncio), not in paho-mqtt's own network thread.
That thread waits on its socket with `select()`, and Python's `select()` on Linux refuses a socket numbered 1024 or higher ("filedescriptor out of range in select()", checked 2026-11-29).
With thousands of viewers open, a reconnect to the broker can be given such a number and never complete; on the event loop the socket is watched with epoll like every other connection.
The load test reproduces the case on purpose: it stops the broker, lets 100 more viewers take the low numbers, and starts it again.

### 6. In front of it: the existing Cloudflare Tunnel

The tunnel that already carries `wss.cheerlights.com` routes by path: `/mqtt` to Mosquitto's WebSocket listener on 9001, everything else to this service on `127.0.0.1:9002`.
The service listens on localhost only, so the tunnel is the only way in, and Cloudflare terminates TLS and absorbs floods.
Two Cloudflare settings that suit the website would refuse scripts and devices here, so this host is exempt from both: the custom rule that blocks requests with no user agent, and the Browser Integrity Check, which refused Python's `urllib` with error 1010.

### 7. Limits and failure

- **Per address:** at most 20 open connections from one client address (Cloudflare's `CF-Connecting-IP`); a 21st is refused with HTTP 429.
- **In all:** 5,000 open connections; past that, HTTP 503.
- **Idle connections:** Cloudflare closes a proxied connection after 100 seconds with nothing on it, so the service pings WebSocket clients every 30 seconds and sends Server-Sent Events a comment line every 25 seconds.
- **Slow readers:** each Server-Sent Events client has a small queue; one that falls 10 messages behind is closed instead of holding memory.
- **Clients that talk:** the feed is one-way; text sent over a WebSocket is ignored, and a message over 1 KB closes the connection.
- **Broker down:** the service keeps the last color and keeps serving it, reconnects to Mosquitto with backoff (1 to 30 seconds), and `/healthz` says the broker is not connected.
- **Service restart:** clients see the connection close; `EventSource` reconnects by itself (the service asks for 5 seconds), and the WebSocket snippet reconnects after 5 seconds.

### 8. Watching it

`/healthz` answers JSON: whether the broker is connected, the current color, and how many WebSocket and Server-Sent Events clients are open.
It is the address an outside check polls.

## Where the pieces live

- This repository: the service (`server/`), its systemd unit and install script (`deploy/`), the demo page and widget (`web/`, served by GitHub Pages), examples (`examples/`), and these docs.
- The CheerLights broker: the running service, under `/opt/cheerlights-live`, as `cheerlights-live.service`.
- Cloudflare: the tunnel's routing and the DNS name, set by the CheerLights account.
