# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
"""Print the CheerLights color, then every change, with Python's standard library only (Server-Sent Events).

uv run examples/follow.py        or        python3 examples/follow.py
"""

import json
import time
import urllib.request

FEED = "https://wss.cheerlights.com"


def follow():
    retry = 1
    while True:
        try:
            request = urllib.request.Request(FEED, headers={"Accept": "text/event-stream"})
            with urllib.request.urlopen(request, timeout=60) as stream:
                retry = 1
                for raw in stream:
                    line = raw.decode().strip()
                    if line.startswith("data: "):
                        color = json.loads(line[6:])
                        print(time.strftime("%H:%M:%S"), color["color"], color["hex"], flush=True)
        except (OSError, ValueError) as error:
            print(f"lost the feed ({error}); trying again in {retry} s", flush=True)
            time.sleep(retry)
            retry = min(retry * 2, 30)


if __name__ == "__main__":
    try:
        follow()
    except KeyboardInterrupt:
        pass
