"""Load test: many viewers on one service, one color change, how long until every viewer has it.

    python server/load_test.py --url http://127.0.0.1:9002 --broker 127.0.0.1 --ws 2000 --sse 500 [--pid N]

Run it next to the service and a test broker, never against the public CheerLights broker: it publishes a
color change. Each viewer sends a distinct CF-Connecting-IP so the per-address limit does not apply (that
header is trusted only because the service is reachable through the tunnel alone).
"""

import argparse
import asyncio
import json
import statistics
import subprocess
import time

import aiohttp


def rss_mb(pid):
    if not pid:
        return None
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmRSS"):
                return int(line.split()[1]) / 1024
    return None


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:9002")
    ap.add_argument("--broker", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=1883)
    ap.add_argument("--ws", type=int, default=2000)
    ap.add_argument("--sse", type=int, default=500)
    ap.add_argument("--pid", type=int, default=0)
    ap.add_argument("--stop-broker", default="", help="shell command that stops the test broker, run under load")
    ap.add_argument("--start-broker", default="", help="shell command that starts it again")
    ap.add_argument("--color", default="green", help="the change to publish; must differ from the current color")
    a = ap.parse_args()

    palette = {"red": "#ff0000", "green": "#008000", "blue": "#0000ff", "purple": "#800080", "orange": "#ffa500"}
    target = {"color": a.color, "hex": palette[a.color]}
    arrived: list[float] = []
    start_change = 0.0
    ready = 0
    all_ready = asyncio.Event()
    done = asyncio.Event()
    total = a.ws + a.sse
    connector = aiohttp.TCPConnector(limit=0)
    session = aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=None))

    def got(data):
        if json.loads(data) == target:
            arrived.append(time.perf_counter() - start_change)
            if len(arrived) == total:
                done.set()

    def mark_ready():
        nonlocal ready
        ready += 1
        if ready == total:
            all_ready.set()

    async def ws_viewer(i):
        ws = await session.ws_connect(a.url, headers={"CF-Connecting-IP": f"10.1.{i // 250}.{i % 250}"})
        await ws.receive()  # the current color
        mark_ready()
        async for msg in ws:
            got(msg.data)
            break
        await ws.close()

    async def sse_viewer(i):
        r = await session.get(a.url, headers={"Accept": "text/event-stream", "CF-Connecting-IP": f"10.2.{i // 250}.{i % 250}"})
        await r.content.readuntil(b"\n\n")  # retry
        await r.content.readuntil(b"\n\n")  # the current color
        mark_ready()
        while True:
            block = await r.content.readuntil(b"\n\n")
            if block.startswith(b"data: "):
                got(block[6:].strip())
                break
        r.close()

    t0 = time.perf_counter()
    tasks = [asyncio.ensure_future(ws_viewer(i)) for i in range(a.ws)]
    tasks += [asyncio.ensure_future(sse_viewer(i)) for i in range(a.sse)]
    await asyncio.wait_for(all_ready.wait(), 120)
    print(f"{total} viewers connected in {time.perf_counter() - t0:.1f}s; service memory {rss_mb(a.pid) or '?'} MB")
    async with session.get(a.url + "/healthz") as r:
        h = await r.json()
        print(f"healthz: {h['websocket_clients']} WebSocket, {h['sse_clients']} SSE")

    if a.stop_broker:
        # Restart the broker under load, the hard way: while it is down, more viewers connect and take the low socket
        # numbers the service's broker connection just released, so its reconnect lands on a number above 1024.
        subprocess.run(a.stop_broker, shell=True, check=True)
        await asyncio.sleep(1)
        extra = [await session.ws_connect(a.url, headers={"CF-Connecting-IP": f"10.3.0.{i}"}) for i in range(100)]
        async with session.get(a.url + "/healthz") as r:
            h = await r.json()
            print(f"broker down; {len(extra)} more viewers joined, broker_connected={h['broker_connected']}")
        subprocess.run(a.start_broker, shell=True, check=True)
        for _ in range(60):
            await asyncio.sleep(1)
            async with session.get(a.url + "/healthz") as r:
                if (await r.json())["broker_connected"]:
                    print("service reconnected to the restarted broker")
                    break
        else:
            print("service did NOT reconnect to the restarted broker within 60 s")
    start_change = time.perf_counter()
    # Published from a separate process (mosquitto_pub), so this process's thousands of sockets cannot get in its way.
    for topic, value in (("cheerlights", target["color"]), ("cheerlightsRGB", target["hex"])):
        subprocess.run(["mosquitto_pub", "-h", a.broker, "-p", str(a.port), "-r", "-t", topic, "-m", value], check=True)
    try:
        await asyncio.wait_for(done.wait(), 60)
    except asyncio.TimeoutError:
        pass
    ms = sorted(x * 1000 for x in arrived)
    if ms:
        print(
            f"change reached {len(ms)} of {total} viewers: median {statistics.median(ms):.0f} ms, "
            f"p99 {ms[max(int(len(ms) * 0.99) - 1, 0)]:.0f} ms, last {ms[-1]:.0f} ms"
        )
    else:
        print(f"change reached NONE of {total} viewers within 60 s")
    print(f"service memory after: {rss_mb(a.pid) or '?'} MB")
    for t in tasks:
        t.cancel()
    await session.close()


if __name__ == "__main__":
    asyncio.run(main())
