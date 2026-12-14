#!/usr/bin/env bash
# Install PaperTrader on an Ubuntu/Debian server (e.g. an Iranian VPS) and keep it running forever.
# Usage, as root, inside the project folder:   bash setup_server.sh
# If pip cannot reach pypi.org from your server, give it a mirror:
#   PIP_INDEX=https://YOUR-MIRROR/simple bash setup_server.sh
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"

read -rsp "Dashboard password (APP_PASSWORD, letters and digits only): " PW; echo
case "$PW" in ''|*[!A-Za-z0-9]*) echo "Password must be letters and digits only."; exit 1;; esac
read -rp "Port [8000]: " PORT; PORT="${PORT:-8000}"

apt-get update -y
apt-get install -y python3 python3-venv python3-pip
python3 -m venv "$DIR/.venv"
if [ -n "$PIP_INDEX" ]; then
  "$DIR/.venv/bin/pip" install -r "$DIR/requirements.txt" -i "$PIP_INDEX"
else
  "$DIR/.venv/bin/pip" install -r "$DIR/requirements.txt"
fi

mkdir -p "$DIR/data"
cat > /etc/papertrader.env <<ENV
APP_PASSWORD=$PW
CANDLE_SOURCES=nobitex,wallex
DATA_DIR=$DIR/data
ENV
chmod 600 /etc/papertrader.env

cat > /etc/systemd/system/papertrader.service <<UNIT
[Unit]
Description=PaperTrader
After=network-online.target

[Service]
WorkingDirectory=$DIR
EnvironmentFile=/etc/papertrader.env
ExecStart=$DIR/.venv/bin/gunicorn app:app --workers 1 --threads 4 --bind 0.0.0.0:$PORT
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable --now papertrader
sleep 3
systemctl --no-pager --lines=5 status papertrader || true
echo
echo "Done. Open  http://SERVER_IP:$PORT  and log in with any username and your password."
echo "Logs:    journalctl -u papertrader -f"
echo "Restart: systemctl restart papertrader"
