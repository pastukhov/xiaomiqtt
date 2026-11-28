"""One MQTT connection per camera so each source has its own Last Will."""

import asyncio
import json
import logging
from time import monotonic
from uuid import uuid4

import paho.mqtt.client as mqtt

from .config import Config
from .gateway import Topics

LOG = logging.getLogger(__name__)


class PublishError(Exception):
  """The MQTT operation could not be acknowledged."""


class Broker:
  def __init__(self, config: Config, topics: Topics, *, status: bool = True):
    self.config = config
    self.status = status
    self.topics = topics
    self.settings_enabled = status and config.settings
    self.preview_enabled = status and config.preview
    self.home_assistant_enabled = self.preview_enabled and config.home_assistant
    self.discovery_message = None
    if self.home_assistant_enabled:
      from .home_assistant import discovery

      topic, payload = discovery(
        topics, settings=self.settings_enabled, bridge_status_topic=config.home_assistant_bridge_status_topic,
      )
      self.discovery_message = (topic, json.dumps(payload, separators=(",", ":")))
    self.preview_requested = asyncio.Event()
    self.preview_until = 0.0
    self.preview_generation = 0
    self._last_preview_request = -1.0
    self.commands = asyncio.Queue(maxsize=16)
    self.settings_seed = {}
    self.client = mqtt.Client(
      mqtt.CallbackAPIVersion.VERSION2,
      client_id=f"xiaomiqtt-{topics.source}-{uuid4().hex[:8]}",
      protocol=mqtt.MQTTv5 if self.settings_enabled or self.preview_enabled else mqtt.MQTTv311,
    )
    self.client.on_connect = self._on_connect
    self.client.on_disconnect = self._on_disconnect
    self.client.on_connect_fail = self._on_connect_fail
    if self.settings_enabled or self.preview_enabled:
      self.client.on_message = self._on_message
      self.client.on_subscribe = self._on_subscribe
    if status:
      self.client.will_set(topics.status, '{"status":"offline"}', qos=1, retain=True)
    self.client.reconnect_delay_set(1, 30)
    self.client.max_queued_messages_set(8)
    if config.mqtt_username is not None:
      self.client.username_pw_set(config.mqtt_username, config.mqtt_password)
    if config.mqtt_tls:
      self.client.tls_set()

  def _on_connect(self, client, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
      LOG.warning("%s MQTT connection rejected (%s)", self.topics.source, reason_code)
      return
    if self.settings_enabled or self.preview_enabled:
      options = mqtt.SubscribeOptions(qos=1, retainAsPublished=True, retainHandling=2)
      if self.settings_enabled:
        client.subscribe(self.topics.settings + "/set", options=options)
        client.subscribe(self.topics.settings, options=mqtt.SubscribeOptions(qos=1, noLocal=True))
      if self.preview_enabled and not self.home_assistant_enabled:
        client.subscribe(self.topics.preview + "/request", options=options)
    if self.discovery_message is not None:
      result = client.publish(*self.discovery_message, qos=1, retain=True)
      if result.rc != mqtt.MQTT_ERR_SUCCESS:
        LOG.warning("%s Home Assistant discovery could not be queued", self.topics.source)
      self.loop.call_soon_threadsafe(self.preview_requested.set)
    if self.status:
      result = client.publish(self.topics.status, '{"status":"online"}', qos=1, retain=True)
      if result.rc != mqtt.MQTT_ERR_SUCCESS:
        LOG.warning("%s MQTT online status could not be queued", self.topics.source)
    LOG.info("%s MQTT connected", self.topics.source)

  def _on_subscribe(self, client, userdata, mid, reason_codes, properties):
    if any(code.is_failure for code in reason_codes):
      LOG.error("%s MQTT subscription rejected", self.topics.source)

  def _on_message(self, client, userdata, message):
    if (self.preview_enabled and not self.home_assistant_enabled
        and message.topic == self.topics.preview + "/request"):
      now = monotonic()
      if not message.retain and message.payload == b"live" and now - self._last_preview_request >= 1:
        self._last_preview_request = now
        self.loop.call_soon_threadsafe(self._request_preview)
      return
    if self.settings_enabled and message.topic == self.topics.settings:
      if message.retain and len(message.payload) <= 4096:
        self.loop.call_soon_threadsafe(self._seed_settings, message.payload)
      return
    if not self.settings_enabled or message.retain or len(message.payload) > 1024 or message.topic != self.topics.settings + "/set":
      return
    self.loop.call_soon_threadsafe(self._enqueue, monotonic(), message.payload)

  def _seed_settings(self, payload):
    try:
      values = json.loads(payload)
    except (ValueError, RecursionError):
      return
    if isinstance(values, dict):
      self.settings_seed = values

  def _request_preview(self):
    self.preview_until = monotonic() + 15
    self.preview_requested.set()

  def _enqueue(self, received, payload):
    try:
      self.commands.put_nowait((received, payload))
    except asyncio.QueueFull:
      LOG.warning("%s settings queue full", self.topics.source)

  def _on_disconnect(self, client, userdata, flags, reason_code, properties):
    if self.preview_enabled:
      self._last_preview_request = -1.0
      self.loop.call_soon_threadsafe(self._expire_preview)
    if reason_code.is_failure:
      LOG.warning("%s MQTT disconnected (%s)", self.topics.source, reason_code)

  def _expire_preview(self):
    self.preview_until = 0
    self.preview_generation += 1
    self.preview_requested.set()

  def _on_connect_fail(self, client, userdata):
    LOG.warning("%s MQTT connection failed; retrying", self.topics.source)

  async def start(self) -> None:
    self.loop = asyncio.get_running_loop()
    self.client.connect_async(self.config.mqtt_host, self.config.mqtt_port, keepalive=20)
    if self.client.loop_start() != mqtt.MQTT_ERR_SUCCESS:
      raise PublishError("Cannot start MQTT loop")

  async def wait_ready(self, timeout: float = 10) -> None:
    try:
      async with asyncio.timeout(timeout):
        while not self.client.is_connected():
          await asyncio.sleep(0.1)
    except TimeoutError:
      raise PublishError("MQTT broker is unavailable") from None

  async def publish(self, topic: str, payload: dict, *, retain: bool = False) -> None:
    if not self.client.is_connected():
      raise PublishError("MQTT broker is disconnected")
    message = self.client.publish(
      topic, json.dumps(payload, separators=(",", ":")), qos=1, retain=retain,
    )
    if message.rc != mqtt.MQTT_ERR_SUCCESS:
      raise PublishError("MQTT could not queue publication")
    try:
      await asyncio.to_thread(message.wait_for_publish, 5)
      if not message.is_published():
        raise PublishError("MQTT publication acknowledgement timed out")
    except RuntimeError:
      raise PublishError("MQTT publication failed") from None

  async def stop(self) -> None:
    if self.status and self.client.is_connected():
      try:
        await self.publish(self.topics.status, {"status": "offline"}, retain=True)
      except PublishError:
        LOG.warning("%s MQTT offline status could not be confirmed", self.topics.source)
    self.client.disconnect()
    await asyncio.to_thread(self.client.loop_stop)
