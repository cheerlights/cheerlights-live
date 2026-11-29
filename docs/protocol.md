# The CheerLights Live feed

The feed serves the current CheerLights color, and each change as it happens, from one address: `wss.cheerlights.com`.
No library, account, or key is needed; it is read-only and open to everyone.

## Three ways to read it

| How | Address | What you get |
|---|---|---|
| WebSocket | `wss://wss.cheerlights.com` | A text message with the current color as soon as the connection opens, then one for each change. |
| Server-Sent Events | `https://wss.cheerlights.com` with `Accept: text/event-stream` | The same messages as `data:` lines. `EventSource` in a browser sets the header and reconnects by itself. |
| HTTP | `GET https://wss.cheerlights.com` | The current color, once. |

Every response allows any origin (`Access-Control-Allow-Origin: *`) and is never cached.

## The message

```json
{"color":"cyan","hex":"#00ffff"}
```

| Field | What it is |
|---|---|
| `color` | The color's name, lower case: one of `red`, `green`, `blue`, `cyan`, `white`, `oldlace`, `purple`, `magenta`, `yellow`, `orange`, `pink`. |
| `hex` | The color as `#rrggbb`, lower case. |

- The name and the HEX value always belong together; the feed pairs them before sending.
- A message is sent only when the color changes, so two messages in a row never carry the same color.
- More fields may be added later.
  Read the ones you need and ignore the rest.
- The palette and its HEX values are defined in [cheerlights-spec](https://github.com/cheerlights/cheerlights-spec) (`colors.json`).

## Examples

A page that turns the CheerLights color and follows every change:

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

The same with Server-Sent Events, which reconnect without any code:

```html
<script>
  new EventSource("https://wss.cheerlights.com").onmessage = (e) =>
    (document.body.style.background = JSON.parse(e.data).hex);
</script>
```

From a terminal:

```bash
curl https://wss.cheerlights.com
curl -N -H "Accept: text/event-stream" https://wss.cheerlights.com
```

Examples for Node.js 22 and later ([`examples/node.mjs`](../examples/node.mjs)) and for Python with no packages ([`examples/follow.py`](../examples/follow.py)) are in `examples/`.

## Staying connected

- A WebSocket stays open as long as you keep it; the server sends a ping every 30 seconds, which browsers and most libraries answer by themselves.
- A Server-Sent Events stream carries a comment line (`: keepalive`) every 25 seconds, and asks clients to wait 5 seconds before reconnecting (`retry: 5000`).
- When the server restarts, WebSocket clients are closed with code 1001 (going away).
  Reconnect after a few seconds; the first message on the new connection is the current color, so nothing is missed except changes made while you were away.
- Reconnect with a growing wait (1, 2, 4, up to 30 seconds) rather than at once in a loop.

## Limits

| Limit | Value | When it is reached |
|---|---|---|
| Open connections from one address | 20 | HTTP 429 |
| Open connections in all | 5,000 | HTTP 503 |
| Size of a message a client sends over the WebSocket | 1 KB | The connection is closed. The feed is one-way, and text from clients is ignored. |

Before the service has its first color (a few seconds after it starts), a plain `GET` answers HTTP 503 with `{"error": "..."}`.

## MQTT

The feed is made from the CheerLights MQTT broker, which stays the source for devices and anything that speaks MQTT:

- `mqtt.cheerlights.com` port 1883, or `wss://wss.cheerlights.com/mqtt` from a browser with an MQTT library.
- Topics `cheerlights` (the name) and `cheerlightsRGB` (the HEX value), among others, retained.

## Health

`https://wss.cheerlights.com/healthz` answers whether the service is connected to the broker, the current color, and how many clients are open.
It returns HTTP 200 when the service is connected to the broker and has a color, and 503 when not.
