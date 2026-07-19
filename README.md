# Airwave

## Quick commands (no Claude needed)

The server runs as a systemd user service and starts on boot; the host key is
set in `~/.config/systemd/user/airwave.service`.

```sh
./tunnel.sh                                # get a shareable public link (prints it)
systemctl --user status airwave          # server: status
systemctl --user restart airwave         # server: restart (e.g. after go build)
systemctl --user stop airwave               # server: stop
journalctl --user -u airwave -f          # server: watch logs (viewer joins etc.)
pkill -f 'cloudflared tunnel --url'        # stop the quick tunnel / kill the link
systemctl --user stop cloudflared-p2pstream   # named tunnel (unused until you own a domain)
```

Host page: `http://localhost:8080/host?key=<your-host-key>` — start sharing there,
friends open the link `tunnel.sh` printed.

Self-hosted screen streaming. Your machine runs a single Go binary that
serves the web UI, relays WebRTC signaling, and acts as an **SFU** (built on
[Pion](https://github.com/pion/webrtc)): your browser encodes the stream
**once** and sends it to the local server, which fans the RTP packets out to
every viewer. No cloud media server involved — everything leaves directly
from your machine.

Compared to the earlier browser-mesh design: encoder CPU is flat regardless
of viewer count. Upload bandwidth still scales per viewer (it all leaves your
uplink either way). One trade-off: the stream is one fixed encode, so quality
no longer adapts per viewer — a viewer on a weak link gets packet loss rather
than a downscaled stream (fixable later with simulcast).

## Run

```sh
go build -o airwave .
./airwave                 # listens on :8080, prints a random host key
./airwave -key mysecret   # stable host key
./airwave -addr :9000     # different port
```

On start it prints two links:

- **Host page** (`/host?key=...`) — open this yourself, click *Start sharing*,
  pick a screen / window / browser tab (tab capture includes audio in Chrome).
- **Viewer page** (`/`) — share this link with friends. They just open it;
  playback starts automatically (click *Unmute* — browsers require muted
  autoplay).

## Letting friends outside your LAN connect

The signaling page needs to be reachable, and WebRTC needs to punch through
NAT. Easiest options, no cloud hosting of your own:

- **cloudflared** (free, no account needed):
  `cloudflared tunnel --url http://localhost:8080`
  — share the `https://….trycloudflare.com` URL it prints. This also gives
  you HTTPS, which some browsers want.
- **Tailscale**: if friends are on your tailnet, share
  `http://<your-tailscale-ip>:8080/` directly; or use `tailscale funnel 8080`
  for a public HTTPS URL.
- **Port forward** `8080` on your router and share `http://<public-ip>:8080/`.

Media uses Google's public STUN server for NAT traversal. If a viewer is
behind a symmetric NAT (some mobile carriers, strict corporate networks),
direct P2P can fail — those viewers would need a TURN relay (e.g. self-hosted
[coturn](https://github.com/coturn/coturn)) added to the `iceServers` lists
in `static/index.html` and `rtcConfig` in `main.go`.

## Capacity

The host browser encodes once; the server sends a copy of that to each
viewer, so upload bandwidth is `bitrate × viewers`. Pick the quality from
the dropdown on the host page (480p30 ≈ 1.2 Mbps/viewer up to 1080p60
≈ 8 Mbps/viewer) — it can be changed mid-stream and the encoder retunes in
place. 5 viewers at 1080p60 ≈ 40 Mbps of uplink; drop to 1080p30 or 720p60
if that's more than your connection has. Encoder CPU does not depend on
viewer count.

## Rooms

Multiple independent streams on one server: append `?room=name` to both the
host URL and the viewer URL.

## Note on content

This gives you self-hosting and privacy — it is not a legal shield.
Streaming copyrighted material to other people can be infringement no matter
where it's hosted. Use accordingly.
