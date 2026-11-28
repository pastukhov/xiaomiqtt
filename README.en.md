# xiaomiqtt · Xiaomi Home → MQTT

[Русский](README.md) · **English**

A Python bridge for Xiaomi `chuangmi.camera.ipc020` cameras. Capture a JPEG over LAN, view several cameras in a local dashboard, adjust camera settings over MQTT, or expose cameras to Home Assistant through MQTT Discovery.

Video travels directly from the camera over TUTK/UDP. The gateway uses a Xiaomi Home account in the **China** region for discovery, new stream credentials, the camera event journal and settings. The dashboard and the optional person detector use the broker independently of the Xiaomi account.

## Capture your first JPEG

Use a Linux host with Docker and LAN access to the camera. A single photo only requires the camera and the Xiaomi account.

```bash
git clone https://github.com/pastukhov/xiaomiqtt.git
cd xiaomiqtt
docker build -t xiaomiqtt .
mkdir -p local
cp config.example.toml local/config.toml
cp endpoints.env.example local/endpoints.env
```

The sample enables automatic discovery. After login the gateway reads supported cameras and their local addresses from your Xiaomi Home inventory.

```bash
xcam() {
  docker run --rm --env-file "$PWD/local/endpoints.env" --network host --user "$(id -u):$(id -g)" \
    -v "$PWD/local:/config" xiaomiqtt -c /config/config.toml "$@"
}
xcam login --qr-image /config/login-qr.png
```

While login is waiting, open **`local/login-qr.png`** on your computer and scan it with Xiaomi Home. If using SSH, copy the PNG from the server first. Login saves `local/login.json` with mode `0600` and removes the QR image. In the same shell, capture a frame:

```bash
xcam discover
xcam photo /config/first.jpg
file local/first.jpg
```

## Automatic discovery

The gateway checks for `ipc020` devices at startup and every 60 seconds. A newly added camera joins MQTT and the dashboard while the gateway runs. Each camera has a stable source name derived from its device ID. On a DHCP address change the gateway reconnects that camera. If an inventory request fails, the current sources keep running.

Run `xcam discover` to list source names, addresses, models and stable IDs. To name a camera, add `front = "cam-0123456789ab"` under `[cameras]` using the ID from the last column. Restart the gateway after editing the config. To restrict the bridge to listed cameras, set `auto_discover = false` under `[xiaomi]`.

## Stream frames and control settings

Set `XIAOMIQTT_MQTT_HOST` and `XIAOMIQTT_MQTT_PORT` in `local/endpoints.env` to your MQTT 5 broker. The gateway, dashboard and detector use the same names. The sample enables previews and settings. For an authenticated broker, export `XIAOMIQTT_MQTT_USERNAME` and `XIAOMIQTT_MQTT_PASSWORD` before starting the containers.

```bash
docker run -d --env-file "$PWD/local/endpoints.env" --name xiaomiqtt-gateway --restart unless-stopped --network host \
  --user "$(id -u):$(id -g)" -e XIAOMIQTT_MQTT_USERNAME -e XIAOMIQTT_MQTT_PASSWORD \
  -v "$PWD/local:/config:ro" xiaomiqtt

docker run --rm --env-file "$PWD/local/endpoints.env" --network host -e XIAOMIQTT_MQTT_USERNAME -e XIAOMIQTT_MQTT_PASSWORD \
  -v "$PWD/local/config.toml:/config/config.toml:ro" xiaomiqtt \
  -c /config/config.toml web
```

Open the [local dashboard](http://127.0.0.1:8097). To reach it from another computer, run `ssh -L 8097:127.0.0.1:8097 user@server` there and open the same URL.

| Topic for `front` | Payload |
| --- | --- |
| `xiaomi/front/preview/frame` | Raw JPEG, QoS 0 |
| `xiaomi/front/event` | Event type, ID and timestamps, QoS 1 |
| `yaic/input/front/image` | JSON with `device`, `event_id` and a Base64 JPEG in `image_b64`, QoS 1 |
| `xiaomi/front/settings` | Retained settings. Send one setting to `xiaomi/front/settings/set` and read confirmation from `xiaomi/front/settings/result`. |

## Deployment addresses

Environment variables override TOML. For the web listener, explicit `--host` and `--port` take precedence. Recreate containers after changing their environment file. [Example environment](endpoints.env.example)

| Variable | Purpose |
| --- | --- |
| `XIAOMIQTT_MQTT_HOST`, `XIAOMIQTT_MQTT_PORT`, `XIAOMIQTT_MQTT_TLS` | Broker address, port and TLS (`true` or `false`) |
| `XIAOMIQTT_PYRAMID_URL` | Full HTTP(S) URL ending in `/detect` for the person detector |
| `XIAOMIQTT_WEB_HOST`, `XIAOMIQTT_WEB_PORT` | Dashboard bind IP and port (default `127.0.0.1:8097`). Binding to a LAN interface makes camera controls accessible to clients on that network. |
| `XIAOMIQTT_CAMERAS` | Optional JSON mapping of source names to IPv4 addresses or stable IDs, replacing the TOML camera table. Automatic discovery needs no camera addresses. |

**Home Assistant.** Enable `home_assistant = true` and `preview = true` under `[mqtt]`, enable MQTT Discovery in Home Assistant, and restart the gateway. This also keeps the preview stream running when the dashboard is closed.

The gateway, dashboard and detector can connect directly to the same broker. Set `journal_events = false` under `[xiaomi]` in the gateway config to send automatic YAIC snapshots only from the person detector. Manual `mqtt --snapshot` requests remain available.

**Local person detection.** Run `xiaomiqtt -c detector.toml detect` against a continuous preview feed. Set `[mqtt].host` to your broker and `[detection].pyramid_url` to your AI Pyramid endpoint. Omit `sources` in automatic mode to follow new cameras, or set `sources = ["front"]` to limit detection. The CPU checks for motion first. For a moving scene, the service POSTs the original JPEG to `/detect` and expects a JSON list of person boxes with `confidence` and pixel coordinates `xyxy`. A positive result publishes `person_detected` and the same JPEG under a shared event ID.

[Example configuration](config.example.toml) · [Detailed reference in Russian](docs/usage.ru.md) · [MIT license](LICENSE) · [Third-party notices](NOTICE)
