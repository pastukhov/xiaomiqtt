"""Loopback HTTP dashboard and bounded MQTT relay."""

import asyncio
from collections import deque
from dataclasses import dataclass
from importlib.resources import files
import ipaddress
import json
import logging
from threading import Lock
from time import monotonic, time
from uuid import uuid4

from aiohttp import web
import paho.mqtt.client as mqtt

from .camera import MAX_JPEG_BYTES, camera_display_name
from .gateway import Topics, topic_source
from .settings import PROPERTIES, SETTINGS_MAX_AGE, known_settings, settings_fingerprint, valid_value


LOG = logging.getLogger(__name__)
FRESH_SECONDS = 5
REQUEST_INTERVAL = 4
MAX_COMMANDS = 16
OUTCOMES = {
  "acknowledged", "busy", "confirmed", "invalid_command", "expired", "camera_unavailable",
  "device_rejected", "unconfirmed", "transport_error",
}


class CommandError(Exception):
  pass


@dataclass
class CameraState:
  status: str | None = None
  settings: dict | None = None
  settings_freshness: dict | None = None
  jpeg: bytes | None = None
  sequence: int = 0
  timestamp: float = 0
  next_request: float = 0
  waiting_since: float = 0
  request: object = None


class Dashboard:
  def __init__(self, config):
    self.config = config
    self.epoch = uuid4().hex
    self.sources = {}
    self.topics = {}
    self.routes = {}
    for source in config.cameras:
      self.add_source(source)
    self.pending = {}
    self._latest = {}
    self._results = deque(maxlen=2 * MAX_COMMANDS)
    self._mailbox_lock = Lock()
    self._mailbox_scheduled = False
    self.client = mqtt.Client(
      mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5,
      client_id=f"xiaomiqtt-web-{uuid4().hex[:8]}",
    )
    self.client.on_connect = self._connect
    self.client.on_disconnect = self._disconnect
    self.client.on_message = self._message
    self.client.on_subscribe = self._subscribed
    self.client.max_queued_messages_set(MAX_COMMANDS)
    self.client.reconnect_delay_set(1, 30)
    if config.mqtt_username is not None:
      self.client.username_pw_set(config.mqtt_username, config.mqtt_password)
    if config.mqtt_tls:
      self.client.tls_set()

  def add_source(self, source):
    self.sources[source] = CameraState()
    topics = self.topics[source] = Topics(source, self.config.prefix)
    routes = {
      topics.status: (source, "status", 1),
      topics.settings: (source, "settings", 1),
      topics.settings + "/freshness": (source, "settings_freshness", 1),
      topics.settings + "/result": (source, "result", 1),
      topics.preview_frame: (source, "frame", 0),
    }
    self.routes.update(routes)
    return routes

  @staticmethod
  def subscribe_routes(client, routes):
    for topic, (_, kind, qos) in routes.items():
      client.subscribe(topic, options=mqtt.SubscribeOptions(
        qos=qos, retainAsPublished=True, retainHandling=2 if kind in {"frame", "result"} else 0,
      ))

  async def start(self):
    self.loop = asyncio.get_running_loop()
    self.client.connect_async(self.config.mqtt_host, self.config.mqtt_port, keepalive=20)
    if self.client.loop_start() != mqtt.MQTT_ERR_SUCCESS:
      raise OSError("Cannot start dashboard MQTT client")

  async def close(self):
    self.client.disconnect()
    await asyncio.to_thread(self.client.loop_stop)

  def _connect(self, client, userdata, flags, reason, properties):
    if reason.is_failure:
      LOG.warning("Dashboard MQTT login rejected (%s)", reason)
      return
    self.subscribe_routes(client, self.routes.copy())
    if self.config.auto_discover:
      client.subscribe(Topics("+", self.config.prefix).status, qos=1)

  def _subscribed(self, client, userdata, mid, reasons, properties):
    if any(reason.is_failure for reason in reasons):
      LOG.warning("Dashboard MQTT subscription rejected")

  def _disconnect(self, client, userdata, flags, reason, properties):
    self.loop.call_soon_threadsafe(self.disconnected)

  def disconnected(self):
    for state in self.sources.values():
      state.status = None
      state.settings_freshness = None
      state.next_request = 0
      state.waiting_since = 0
      state.request = None
    for future in self.pending.values():
      if not future.done():
        future.set_exception(CommandError("disconnected"))

  def _message(self, client, userdata, msg):
    route = self.routes.get(msg.topic)
    if route is None:
      source = topic_source(msg.topic, self.config.prefix, "/status") if self.config.auto_discover else None
      if source is None:
        return
      kind = "status"
    else:
      source, kind, _ = route
    if kind in {"frame", "result"} and msg.retain:
      return
    if len(msg.payload) > (MAX_JPEG_BYTES if kind == "frame" else 4096):
      return
    # Hand off at most one frame per source to the HTTP loop even if it is busy.
    with self._mailbox_lock:
      if kind == "status" and source not in self.sources and len(self._latest) >= 256:
        return
      if kind == "result":
        self._results.append((source, msg.payload))
      else:
        self._latest[source, kind] = (msg.payload, monotonic())
      if not self._mailbox_scheduled:
        self._mailbox_scheduled = True
        self.loop.call_soon_threadsafe(self._deliver_latest)

  def _deliver_latest(self):
    with self._mailbox_lock:
      latest, self._latest = self._latest, {}
      results = list(self._results)
      self._results.clear()
      self._mailbox_scheduled = False
    for (source, kind), (payload, timestamp) in latest.items():
      self.receive(source, kind, payload, timestamp)
    for source, payload in results:
      self.receive(source, "result", payload)

  def receive(self, source, kind, payload, timestamp=None):
    if source not in self.sources:
      if not self.config.auto_discover or kind != "status" or len(self.sources) >= 128:
        return
      try:
        incoming = json.loads(payload)
      except (ValueError, RecursionError):
        return
      if not isinstance(incoming, dict) or incoming.get("status") != "online":
        return
      self.subscribe_routes(self.client, self.add_source(source))
    state = self.sources[source]
    if kind == "frame":
      if payload.startswith(b"\xff\xd8") and payload.endswith(b"\xff\xd9"):
        state.jpeg = payload
        state.sequence += 1
        state.timestamp = monotonic() if timestamp is None else timestamp
      return
    try:
      message = json.loads(payload)
    except (ValueError, RecursionError):
      return
    if not isinstance(message, dict):
      return
    if kind == "status":
      status = message.get("status")
      state.status = status if status in ("online", "offline") else None
    elif kind == "settings":
      settings = known_settings(message)
      if settings:
        state.settings = (state.settings or {}) | settings
    elif kind == "settings_freshness":
      checked_at = message.get("checked_at")
      fresh = message.get("fresh")
      values_id = message.get("values_id")
      status = message.get("status")
      if (type(checked_at) is int and isinstance(fresh, list) and isinstance(values_id, str)
          and status in ("fresh", "partial", "unavailable")):
        state.settings_freshness = {
          "checked_at": checked_at, "status": status, "values_id": values_id,
          "fresh": [key for key in fresh if isinstance(key, str) and key in PROPERTIES],
        }
    elif kind == "result":
      ident = message.get("request_id")
      status = message.get("status")
      if isinstance(ident, str) and isinstance(status, str) and status in OUTCOMES:
        future = self.pending.get((source, ident))
        if future is not None and not future.done():
          future.set_result({"request_id": ident, "status": status})

  def state(self, source, now=None):
    state = self.sources[source]
    video = "waiting"
    now = monotonic() if now is None else now
    if state.jpeg is not None:
      video = "live" if now - state.timestamp <= FRESH_SECONDS else "stale"
    elif state.status == "offline" or (state.waiting_since and now - state.waiting_since >= 15):
      video = "unavailable"
    freshness = state.settings_freshness
    fresh = []
    if state.status == "online" and freshness and 0 <= int(time()) - freshness["checked_at"] <= SETTINGS_MAX_AGE:
      if (freshness["status"] in ("fresh", "partial")
          and freshness["values_id"] == settings_fingerprint(state.settings or {})):
        fresh = [key for key in freshness["fresh"] if key in (state.settings or {})]
    return {
      "display_name": camera_display_name(source),
      "status": state.status, "settings": state.settings,
      "settings_fresh": fresh, "video": video, "sequence": state.sequence,
    }

  def request_preview(self, source):
    state = self.sources[source]
    now = monotonic()
    if self.config.home_assistant:
      state.waiting_since = state.waiting_since or now
      return
    if now < state.next_request or not self.client.is_connected():
      return
    if state.request is not None and not state.request.is_published():
      return
    state.next_request = now + REQUEST_INTERVAL
    message = self.client.publish(self.topics[source].preview + "/request", b"live", qos=0)
    if message.rc == mqtt.MQTT_ERR_SUCCESS:
      state.request = message
      state.waiting_since = state.waiting_since or now

  async def set_property(self, source, name, value, timeout=25):
    if name == "pan":
      if value not in ("left", "right"):
        raise CommandError("invalid_command")
    elif name not in PROPERTIES or name == "motion_tracking" or not valid_value(name, value):
      raise CommandError("invalid_command")
    if not self.client.is_connected():
      raise CommandError("disconnected")
    if len(self.pending) >= MAX_COMMANDS or any(camera == source for camera, _ in self.pending):
      raise CommandError("busy")
    ident = uuid4().hex
    key = (source, ident)
    future = asyncio.get_running_loop().create_future()
    self.pending[key] = future
    try:
      properties = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
      properties.MessageExpiryInterval = 15
      payload = {name: value, "request_id": ident}
      if name == "pan":
        payload["expires_at"] = int(time()) + 15
      result = self.client.publish(self.topics[source].settings + "/set",
                                   json.dumps(payload), qos=0 if name == "pan" else 1,
                                   properties=properties)
      if result.rc != mqtt.MQTT_ERR_SUCCESS:
        raise CommandError("disconnected")
      async with asyncio.timeout(timeout):
        return await future
    except TimeoutError:
      raise CommandError("timeout") from None
    finally:
      self.pending.pop(key, None)


def create_app(panel, port, host="127.0.0.1"):
  address = ipaddress.ip_address(host) if host != "localhost" else ipaddress.ip_address("127.0.0.1")
  @web.middleware
  async def check_host(request, handler):
    local = address
    if address.is_unspecified:
      local = ipaddress.ip_address(request.transport.get_extra_info("sockname")[0])
    name = f"[{local}]" if local.version == 6 else str(local)
    names = {name, "localhost"} if local.is_loopback else {name}
    allowed = {f"{n}:{port}" for n in names}
    if port == 80:
      allowed.update(names)
    if request.host not in allowed:
      raise web.HTTPForbidden()
    response = await handler(request)
    response.headers.update({
      "Cache-Control": "no-store",
      "X-Content-Type-Options": "nosniff",
      "Cross-Origin-Resource-Policy": "same-origin",
      "Content-Security-Policy": (
        "default-src 'self'; img-src 'self' blob:; frame-ancestors 'none'; "
        "object-src 'none'; base-uri 'none'; form-action 'none'"
      ),
    })
    return response

  app = web.Application(middlewares=[check_host], client_max_size=2048)
  assets = files("xiaomiqtt").joinpath("static")

  def static(name, content_type):
    async def get(request):
      return web.Response(body=assets.joinpath(name).read_bytes(), content_type=content_type)
    return get

  def source_for(request):
    source = request.match_info["source"]
    if source not in panel.sources:
      raise web.HTTPNotFound()
    return source

  async def state(request):
    return web.json_response({
      "mqtt": panel.client.is_connected(),
      "epoch": panel.epoch,
      "cameras": {source: panel.state(source) for source in panel.sources},
    })

  async def frame(request):
    if request.headers.get("X-Xiaomiqtt-Preview") != "1":
      raise web.HTTPForbidden()
    source = source_for(request)
    panel.request_preview(source)
    camera = panel.sources[source]
    if camera.jpeg is None or request.query.get("after") == str(camera.sequence):
      return web.Response(status=204)
    return web.Response(body=camera.jpeg, content_type="image/jpeg",
                        headers={
                          "X-Frame-Sequence": str(camera.sequence),
                          "X-Frame-Epoch": panel.epoch,
                        })

  async def command(request):
    if request.headers.get("Origin") != f"http://{request.host}":
      raise web.HTTPForbidden()
    if request.content_type != "application/json":
      raise web.HTTPUnsupportedMediaType()
    source = source_for(request)
    try:
      values = await request.json()
      if not isinstance(values, dict) or len(values) != 1:
        raise ValueError
      name, value = next(iter(values.items()))
      return web.json_response(await panel.set_property(source, name, value))
    except (ValueError, RecursionError):
      return web.json_response({"status": "invalid_command"}, status=400)
    except CommandError as error:
      status = {"busy": 409, "disconnected": 503, "timeout": 504}.get(str(error), 400)
      return web.json_response({"status": str(error)}, status=status)

  app.add_routes([
    web.get("/", static("index.html", "text/html")),
    web.get("/app.js", static("app.js", "text/javascript")),
    web.get("/style.css", static("style.css", "text/css")),
    web.get("/api/state", state),
    web.get("/api/frame/{source}", frame),
    web.post("/api/settings/{source}", command),
  ])
  return app


async def serve(config, port, host="127.0.0.1"):
  if not 1 <= port <= 65535:
    raise ValueError("Invalid web port")
  panel = Dashboard(config)
  runner = web.AppRunner(create_app(panel, port, host), shutdown_timeout=2, access_log=None)
  try:
    await panel.start()
    await runner.setup()
    await web.TCPSite(runner, host, port).start()
    LOG.info("Dashboard listening on %s port %d", host, port)
    await asyncio.Future()
  finally:
    await runner.cleanup()
    await panel.close()
