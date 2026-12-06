#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
root="$PWD"
host="${1:?Supply the provisioned public DNS name}"
python="${PULSE_PYTHON:-/opt/sentinel-pilot-venv/bin/python}"
state=/opt/edit-pulse-state
install -d -m 0700 "$state"
# Keep the public root separate from the repository and credentials.
install -d -m 0755 "$state/public"
install -m 0644 pulse/public/index.html pulse/public/pulse.css pulse/public/pulse.js "$state/public/"
if [[ ! -f "$state/runtime.env" ]]; then
  collector="$(openssl rand -hex 24)"
  viewer="$(openssl rand -hex 24)"
  accounts="$(jq -cn --arg c "$collector" --arg v "$viewer"     '{($c):{tenant:"pulse",actor:"collector",role:"collector"},($v):{tenant:"pulse",actor:"viewer",role:"viewer"}}')"
  expected='{"pulse":[{"pipeline":"wikipedia-edit-pulse","source":"kafka","resource":"kafka/pulse-edits","signal":"consumer_lag","max_age_seconds":90},{"pipeline":"wikipedia-edit-pulse","source":"flink","resource":"flink/wikipedia-edit-pulse","signal":"checkpoint_failures","max_age_seconds":120},{"pipeline":"wikipedia-edit-pulse","source":"kafka","resource":"kafka/pulse-summaries","signal":"freshness_delay","max_age_seconds":90}]}'
  cat >"$state/runtime.env" <<ENV
SENTINEL_DEMO=0
SENTINEL_MONITOR_ONLY=1
SENTINEL_DB=$state/sentinel.db
SENTINEL_ACCOUNTS='$accounts'
SENTINEL_EXPECTED_SOURCES='$expected'
PULSE_SENTINEL_URL=http://127.0.0.1:31106
PULSE_COLLECTOR_TOKEN=$collector
PULSE_VIEWER_TOKEN=$viewer
ENV
fi
cat >"$state/Caddyfile" <<CONFIG
$host {
  root * /srv
  header {
    X-Content-Type-Options nosniff
    Referrer-Policy no-referrer
    Content-Security-Policy "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; object-src 'none'"
  }
  @snapshot path /data.json
  header @snapshot Cache-Control "no-store"
  file_server
}
CONFIG
cat >/etc/systemd/system/edit-pulse.service <<UNIT
[Unit]
Description=Wikipedia Edit Pulse Kafka and Flink data services
After=docker.service network-online.target
Requires=docker.service

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=$root
Environment=PATH=$(dirname "$python"):/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin
ExecStart=/bin/bash $root/pulse/start.sh
TimeoutStartSec=300

[Install]
WantedBy=multi-user.target
UNIT
for mode in sentinel produce snapshot monitor; do
  if [[ "$mode" == sentinel ]]; then
    cmd="$python -m uvicorn sentinel.app:app --host 127.0.0.1 --port 31106 --no-access-log"
  else
    cmd="$python -m pulse.run $mode --snapshot $state/public/data.json"
  fi
  cat >"/etc/systemd/system/edit-pulse-$mode.service" <<UNIT
[Unit]
Description=Wikipedia Edit Pulse $mode
After=edit-pulse.service
Requires=edit-pulse.service

[Service]
WorkingDirectory=$root
EnvironmentFile=$state/runtime.env
ExecStart=$cmd
Restart=on-failure
RestartSec=8
UMask=0022

[Install]
WantedBy=multi-user.target
UNIT
done
systemctl daemon-reload
systemctl enable edit-pulse.service edit-pulse-{sentinel,produce,snapshot,monitor}.service
systemctl start edit-pulse.service
systemctl restart edit-pulse-{sentinel,produce,snapshot,monitor}.service
if docker container inspect edit-pulse-web >/dev/null 2>&1; then
  docker rm -f edit-pulse-web
fi
docker run -d --name edit-pulse-web --restart unless-stopped -p 80:80 -p 443:443 \
  -v "$state/Caddyfile:/etc/caddy/Caddyfile:ro" -v "$state/public:/srv:ro" \
  -v edit-pulse-caddy:/data caddy:2.10.2-alpine
