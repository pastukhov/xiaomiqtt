"""MQTT 5 transport for the standalone preview detector."""

import asyncio
import json
import logging
from contextlib import suppress
from math import ceil
from socket import SHUT_RDWR
from threading import Event as ThreadEvent
from time import monotonic
from uuid import uuid4

import aiohttp
import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from .config import DetectionConfig
from .detection import Detector, Frame, FrameInbox, Pyramid
from .events import now_ms
from .gateway import Topics, topic_source
from .mqtt import PublishError

LOG = logging.getLogger(__name__)


class Connection:
  def __init__(self, client: mqtt.Client):
    self.client = client
    self.startup_done = asyncio.Event()
    self.closed = asyncio.Event()
    self.lost = ThreadEvent()
    self.subscribed: set[str] = set()
    self.ack: tuple[int, asyncio.Future] | None = None

  def acknowledge(self, mid, reason) -> None:
    if self.ack is not None and self.ack[0] == mid:
      _, acknowledged = self.ack
      if not acknowledged.done():
        acknowledged.set_result(reason)

  def retire(self) -> None:
    self.lost.set()
    self.startup_done.set()
    self.closed.set()
    if self.ack is not None:
      self.ack[1].cancel()


class DetectionBroker:
  def __init__(self, config: DetectionConfig, inbox: FrameInbox):
    self.config = config
    self.inbox = inbox
    self.loop = asyncio.get_running_loop()
    self.topics = {Topics(source, config.prefix).preview_frame: source for source in (config.sources or ("+",))}
    self.link: Connection | None = None

  @property
  def connection(self) -> Connection | None:
    link = self.link
    if link is not None and link.subscribed and not link.lost.is_set() and link.client.is_connected():
      return link
    return None

  def new_connection(self) -> Connection:
    # The application owns retries and expiry. A new client has no unacknowledged
    # Paho publications to replay after a disconnect.
    client = mqtt.Client(
      mqtt.CallbackAPIVersion.VERSION2,
      client_id=f"xiaomiqtt-detect-{uuid4().hex[:12]}",
      protocol=mqtt.MQTTv5,
      reconnect_on_failure=False,
    )
    link = Connection(client)

    def unavailable(detail):
      link.lost.set()
      LOG.warning("Detector MQTT %s", detail)
      self.loop.call_soon_threadsafe(link.retire)

    def connected(client, userdata, flags, reason, properties):
      if reason.is_failure:
        unavailable(f"connection rejected ({reason})")
        return
      options = mqtt.SubscribeOptions(qos=0, retainAsPublished=True, retainHandling=2)
      result, _ = client.subscribe([(topic, options) for topic in self.topics])
      if result != mqtt.MQTT_ERR_SUCCESS:
        unavailable("could not subscribe to preview frames")

    def subscribed(client, userdata, mid, reasons, properties):
      link.subscribed = {topic for topic, reason in zip(self.topics, reasons) if not reason.is_failure}
      if not link.subscribed:
        unavailable("preview subscriptions rejected")
        return
      for topic in self.topics.keys() - link.subscribed:
        LOG.warning("%s MQTT preview subscription rejected", self.topics[topic])
      LOG.info("Detector MQTT subscribed to %d preview topics", len(link.subscribed))
      self.loop.call_soon_threadsafe(link.startup_done.set)

    def received(client, userdata, message):
      if link.lost.is_set() or message.retain or not 0 < len(message.payload) <= self.config.max_jpeg_bytes:
        return
      if message.topic in link.subscribed:
        source = self.topics[message.topic]
      elif not self.config.sources and link.subscribed:
        source = topic_source(message.topic, self.config.prefix, "/preview/frame")
      else:
        return
      if source is not None:
        self.inbox.offer(source, Frame(message.payload, monotonic(), now_ms(), link))

    def disconnected(client, userdata, flags, reason, properties):
      if not link.lost.is_set():
        unavailable(f"disconnected ({reason})")

    def published(client, userdata, mid, reason, properties):
      self.loop.call_soon_threadsafe(link.acknowledge, mid, reason)

    client.on_connect = connected
    client.on_connect_fail = lambda client, userdata: unavailable("connection failed")
    client.on_subscribe = subscribed
    client.on_message = received
    client.on_disconnect = disconnected
    client.on_publish = published
    client.connect_timeout = 3
    client.max_queued_messages_set(1)
    client.max_inflight_messages_set(1)
    if self.config.mqtt_username is not None:
      client.username_pw_set(self.config.mqtt_username, self.config.mqtt_password)
    if self.config.mqtt_tls:
      client.tls_set()
    return link

  async def run(self) -> None:
    delay = 1
    while True:
      link = self.new_connection()
      self.link = link
      client = link.client
      try:
        client.connect_async(self.config.mqtt_host, self.config.mqtt_port, keepalive=15, clean_start=True)
        if client.loop_start() != mqtt.MQTT_ERR_SUCCESS:
          raise RuntimeError("Cannot start detector MQTT loop")
        try:
          async with asyncio.timeout(5):
            await link.startup_done.wait()
        except TimeoutError:
          LOG.warning("Detector MQTT subscription acknowledgement timed out")
        else:
          await link.closed.wait()
      finally:
        link.retire()
        self.link = None
        # Abort the old socket so Paho cannot flush queued frames during teardown.
        sock = client.socket()
        if sock is not None:
          with suppress(OSError):
            sock.shutdown(SHUT_RDWR)
        client.disconnect()
        await asyncio.to_thread(client.loop_stop)
      if link.subscribed:
        delay = 1
      await asyncio.sleep(delay)
      delay = min(delay * 2, 30)

  async def publish(self, topic: str, payload: dict, deadline: float) -> None:
    serialized = json.dumps(payload, separators=(",", ":"))
    link = self.connection
    if link is None:
      raise PublishError("MQTT broker is disconnected")
    remaining = deadline - monotonic()
    if remaining <= 0:
      raise PublishError("frame expired")
    properties = Properties(PacketTypes.PUBLISH)
    properties.MessageExpiryInterval = ceil(remaining)
    message = link.client.publish(topic, serialized, qos=1, retain=False, properties=properties)
    if message.rc != mqtt.MQTT_ERR_SUCCESS:
      link.retire()
      raise PublishError("MQTT could not queue publication")
    acknowledged = self.loop.create_future()
    link.ack = (message.mid, acknowledged)
    try:
      async with asyncio.timeout(min(2, remaining)):
        reason = await acknowledged
      if reason.is_failure:
        raise PublishError(f"MQTT rejected publication ({reason})")
    except TimeoutError:
      link.retire()
      raise PublishError("MQTT publication timed out") from None
    except asyncio.CancelledError:
      if asyncio.current_task().cancelling():
        raise
      raise PublishError("MQTT disconnected during publication") from None
    finally:
      link.ack = None


async def run_detection(config: DetectionConfig) -> None:
  inbox = FrameInbox(asyncio.get_running_loop())
  broker = DetectionBroker(config, inbox)
  async with aiohttp.ClientSession() as session:
    pyramid = Pyramid(session, config.pyramid_url, config.request_timeout)
    detector = Detector(config, pyramid, broker)
    async with asyncio.TaskGroup() as tasks:
      tasks.create_task(broker.run())
      tasks.create_task(detector.run(inbox))
