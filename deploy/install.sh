#!/bin/sh
# Install or update CheerLights Live on a Linux machine with systemd and Python 3.10 or later, next to an MQTT
# broker that carries the CheerLights topics. Run as root from a checkout of this repository:
#
#   sudo sh deploy/install.sh
#
# It installs into /opt/cheerlights-live (code and a virtual environment with hash-pinned packages), installs
# the systemd unit, restarts the service, and checks /healthz. Put a TLS proxy or tunnel in front of
# 127.0.0.1:9002 to serve it publicly (docs/architecture.md).
set -eu
cd "$(dirname "$0")/.."

if ! python3 -c 'import ensurepip, venv' 2>/dev/null; then
  apt-get install -y -q python3-venv
fi

install -d -m 0755 /opt/cheerlights-live
install -m 0644 server/cheerlights_live.py /opt/cheerlights-live/cheerlights_live.py
install -m 0644 deploy/requirements.txt /opt/cheerlights-live/requirements.txt
[ -x /opt/cheerlights-live/venv/bin/python ] || python3 -m venv /opt/cheerlights-live/venv
/opt/cheerlights-live/venv/bin/python -m pip install -q --disable-pip-version-check --require-hashes \
  -r /opt/cheerlights-live/requirements.txt

install -m 0644 deploy/cheerlights-live.service /etc/systemd/system/cheerlights-live.service
systemctl daemon-reload
systemctl enable cheerlights-live.service >/dev/null
systemctl restart cheerlights-live.service

for i in 1 2 3 4 5 6 7 8 9 10; do
  if curl -fsS http://127.0.0.1:9002/healthz; then echo; exit 0; fi
  sleep 1
done
echo "cheerlights-live did not become healthy; see: journalctl -u cheerlights-live -n 50" >&2
exit 1
