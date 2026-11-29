"""End-to-end check against a real Mosquitto in Docker (never the public CheerLights broker).

    uv run python server/check_with_broker.py

It starts eclipse-mosquitto on a spare port, runs the service against it, and checks with real clients that:
the retained color is served at once; a change arrives once, paired, on WebSocket and Server-Sent Events;
the last color is kept and /healthz turns false while the broker is down; and everything recovers after.
"""

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time

import aiohttp
import paho.mqtt.client as mqtt

BROKER_PORT, SERVICE_PORT = 18830, 19002
NAME = "cheerlights-live-check"
BASE = f"http://127.0.0.1:{SERVICE_PORT}"


def docker(*args, check=True):
    return subprocess.run(["docker", *args], check=check, capture_output=True, text=True)


def start_broker():
    conf = os.path.join(tempfile.mkdtemp(), "mosquitto.conf")
    with open(conf, "w") as f:
        f.write("listener 1883\nallow_anonymous true\npersistence false\n")
    docker("rm", "-f", NAME, check=False)
    docker(
        "run",
        "-d",
        "--name",
        NAME,
        "-p",
        f"{BROKER_PORT}:1883",
        "-v",
        f"{conf}:/mosquitto/config/mosquitto.conf:ro",
        "eclipse-mosquitto:2",
    )
    for _ in range(50):
        try:
            c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
            c.connect("127.0.0.1", BROKER_PORT)
            c.disconnect()
            return
        except OSError:
            time.sleep(0.2)
    sys.exit("broker did not start")


def publish(pairs):
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    c.connect("127.0.0.1", BROKER_PORT)
    c.loop_start()
    for topic, value in pairs:
        c.publish(topic, value, qos=1, retain=True).wait_for_publish()
    c.loop_stop()
    c.disconnect()


async def health(session):
    async with session.get(BASE + "/healthz") as r:
        return r.status, await r.json()


async def main():
    results = []

    def check(label, ok, detail=""):
        results.append(ok)
        print(("PASS " if ok else "FAIL ") + label + (f"  ({detail})" if detail else ""))

    start_broker()
    publish([("cheerlights", "red"), ("cheerlightsRGB", "#FF0000")])
    env = {**os.environ, "CHEERLIGHTS_LIVE_MQTT_PORT": str(BROKER_PORT), "CHEERLIGHTS_LIVE_LISTEN_PORT": str(SERVICE_PORT)}
    here = os.path.dirname(os.path.abspath(__file__))
    service = subprocess.Popen([sys.executable, os.path.join(here, "cheerlights_live.py")], env=env)
    try:
        async with aiohttp.ClientSession() as s:
            for _ in range(50):
                try:
                    status, body = await health(s)
                    if status == 200:
                        break
                except aiohttp.ClientError:
                    pass
                await asyncio.sleep(0.2)
            check("service healthy with the retained color", status == 200 and body["color"]["color"] == "red", str(body))

            async with s.get(BASE + "/") as r:
                check("GET returns the retained color", await r.json() == {"color": "red", "hex": "#ff0000"})

            ws = await s.ws_connect(BASE + "/")
            first = json.loads((await ws.receive(timeout=3)).data)
            check("WebSocket gets the current color first", first == {"color": "red", "hex": "#ff0000"}, str(first))
            sse = await s.get(BASE + "/", headers={"Accept": "text/event-stream"})
            sse_buf = await sse.content.readuntil(b"\n\n") + await sse.content.readuntil(b"\n\n")
            check("SSE gets retry and the current color", b'"red"' in sse_buf and b"retry: 5000" in sse_buf)

            # A change, published the way CheerLights does: name and HEX as two messages.
            t0 = time.perf_counter()
            publish([("cheerlights", "orange"), ("cheerlightsRGB", "#FFA500")])
            got = json.loads((await ws.receive(timeout=3)).data)
            ms = (time.perf_counter() - t0) * 1000
            check("WebSocket gets the change, paired", got == {"color": "orange", "hex": "#ffa500"}, f"{got}, {ms:.0f} ms")
            extra = None
            try:
                extra = await ws.receive(timeout=1)
            except asyncio.TimeoutError:
                pass
            check("only one message for the change", extra is None, str(extra))
            line = await asyncio.wait_for(sse.content.readuntil(b"\n\n"), 3)
            check("SSE gets the change", b'"orange"' in line, line.decode().strip())

            docker("stop", NAME)
            await asyncio.sleep(2)
            status, body = await health(s)
            check("broker down: /healthz says so", status == 503 and body["broker_connected"] is False, str(body))
            async with s.get(BASE + "/") as r:
                check("broker down: the last color is still served", (await r.json())["color"] == "orange")

            docker("start", NAME)
            for _ in range(80):
                status, body = await health(s)
                if status == 200:
                    break
                await asyncio.sleep(0.5)
            check("broker back: the service reconnects", status == 200, str(body))
            publish([("cheerlightsRGB", "#800080"), ("cheerlights", "purple")])
            got = json.loads((await ws.receive(timeout=5)).data)
            check("after the outage, changes arrive again", got == {"color": "purple", "hex": "#800080"}, str(got))

            await ws.close()
            sse.close()
            await asyncio.sleep(1.5)
            _, body = await health(s)
            check(
                "closed clients free their slots at once", body["websocket_clients"] == 0 and body["sse_clients"] == 0, str(body)
            )

            # Restart the service: WebSocket clients are told 1001, going away.
            ws = await s.ws_connect(BASE + "/")
            await ws.receive(timeout=3)
            service.terminate() if os.name == "nt" else service.send_signal(15)
            msg = await ws.receive(timeout=5)
            check(
                "service stop closes WebSockets (1001 on Linux)",
                msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR),
                f"{msg.type} {msg.data}",
            )
    finally:
        service.kill()
        docker("rm", "-f", NAME, check=False)
    print(f"{sum(results)} of {len(results)} passed")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    asyncio.run(main())
