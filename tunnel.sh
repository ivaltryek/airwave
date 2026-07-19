#!/usr/bin/env bash
# Start (or restart) a Cloudflare quick tunnel to Airwave and print the public link.
set -e

# Pick up the host key from the running service (or $AIRWAVE_KEY if set).
KEY="${AIRWAVE_KEY:-$(systemctl --user show airwave -p ExecStart --value 2>/dev/null | grep -o '\-key [^ ;]*' | awk '{print $2}')}"

pkill -f 'cloudflared tunnel --url' 2>/dev/null || true
sleep 0.5
nohup "$HOME/.local/bin/cloudflared" tunnel --url http://localhost:8080 > /tmp/airwave-tunnel.log 2>&1 &
echo "waiting for tunnel..."
for i in $(seq 1 30); do
  url=$(grep -o 'https://[a-z0-9-]*\.trycloudflare\.com' /tmp/airwave-tunnel.log | head -1)
  [ -n "$url" ] && break
  sleep 1
done
if [ -z "$url" ]; then
  echo "tunnel failed to start — see /tmp/airwave-tunnel.log" >&2
  exit 1
fi
echo
echo "  Share with friends:  $url"
echo "  Your host page:      http://localhost:8080/host?key=${KEY:-<your-host-key>}"
