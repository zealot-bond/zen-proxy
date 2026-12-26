#!/usr/bin/env bash
# Install Cloudflare WARP client, register anonymously, and start its local
# HTTP proxy so only zen-proxy upstream traffic egresses through WARP.
# Exits 0 even if WARP cannot be enabled: writes proxy= so lanes can fall back
# to direct egress instead of taking the public URL down.
set -euo pipefail

PORT="${1:-40000}"
GH_OUT="${GITHUB_OUTPUT:-/dev/null}"

log() { echo "[warp] $*"; }

setup_warp() {
  set -euo pipefail

  if ! command -v warp-cli >/dev/null 2>&1; then
    log "Installing cloudflare-warp..."
    curl -fsSL https://pkg.cloudflareclient.com/pubkey.gpg \
      | sudo gpg --yes --dearmor --output /usr/share/keyrings/cloudflare-warp-archive-keyring.gpg
    CODENAME="$(lsb_release -cs)"
    echo "deb [arch=amd64 signed-by=/usr/share/keyrings/cloudflare-warp-archive-keyring.gpg] https://pkg.cloudflareclient.com/ ${CODENAME} main" \
      | sudo tee /etc/apt/sources.list.d/cloudflare-client.list >/dev/null
    sudo apt-get update -qq
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq cloudflare-warp
  fi

  local ready=0
  for i in $(seq 1 30); do
    if sudo warp-cli --accept-tos status >/dev/null 2>&1; then ready=1; break; fi
    sleep 1
  done
  if [ "${ready}" -ne 1 ]; then
    log "warp-svc not ready; trying systemctl start..."
    sudo systemctl enable --now warp-svc >/dev/null 2>&1 || true
    for i in $(seq 1 20); do
      if sudo warp-cli --accept-tos status >/dev/null 2>&1; then ready=1; break; fi
      sleep 1
    done
  fi
  if [ "${ready}" -ne 1 ]; then
    log "starting warp-svc manually..."
    sudo sh -c 'nohup /usr/bin/warp-svc >/tmp/warp-svc.log 2>&1 &' || true
    for i in $(seq 1 20); do
      if sudo warp-cli --accept-tos status >/dev/null 2>&1; then ready=1; break; fi
      sleep 1
    done
  fi
  if [ "${ready}" -ne 1 ]; then
    log "warp-svc log:"
    sudo cat /tmp/warp-svc.log 2>/dev/null || true
    return 1
  fi

  log "Registering WARP client..."
  local reg=0
  for i in $(seq 1 5); do
    if sudo warp-cli --accept-tos registration new; then reg=1; break; fi
    if sudo warp-cli --accept-tos registration show >/dev/null 2>&1; then reg=1; break; fi
    log "registration attempt ${i}/5 failed; retrying..."
    sleep 4
  done
  if [ "${reg}" -ne 1 ]; then
    log "WARP registration failed."
    sudo warp-cli --accept-tos registration show || true
    return 1
  fi

  log "Configuring WARP local proxy on 127.0.0.1:${PORT}..."
  sudo warp-cli --accept-tos mode proxy
  sudo warp-cli --accept-tos proxy port "${PORT}"
  sudo warp-cli --accept-tos connect

  local trace warp_ok=0
  for i in $(seq 1 30); do
    trace="$(curl -sS --max-time 10 -x "http://127.0.0.1:${PORT}" https://www.cloudflare.com/cdn-cgi/trace 2>/dev/null || true)"
    if echo "${trace}" | grep -qE '^warp=(on|plus)'; then
      warp_ok=1
      break
    fi
    if [ "${i}" -eq 1 ] || [ "${i}" -eq 10 ] || [ "${i}" -eq 20 ]; then
      log "waiting for WARP proxy (${i}/30): $(echo "${trace}" | grep -E '^(warp|ip)=' | tr '\n' ' ' || true) status=$(sudo warp-cli --accept-tos status 2>&1 | tr '\n' ' ' | cut -c1-140)"
    fi
    sleep 2
  done
  if [ "${warp_ok}" -ne 1 ]; then
    log "WARP proxy did not come up. status:"
    sudo warp-cli --accept-tos status || true
    return 1
  fi

  log "WARP connected:"
  echo "${trace}" | grep -E '^(ip|warp|loc|colo)=' || true
  echo "proxy=http://127.0.0.1:${PORT}" >> "$GH_OUT"
}

if setup_warp; then
  exit 0
fi

echo "::warning::Cloudflare WARP setup failed; lane will run without WARP proxy."
echo "proxy=" >> "$GH_OUT"
exit 0
