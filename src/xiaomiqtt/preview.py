"""One on-demand TUTK decoder per camera, shared by the panel and YAIC."""

import asyncio
import logging
from io import BytesIO
from time import monotonic

import paho.mqtt.client as mqtt
from PIL import Image

from .camera import CODECS, MAX_JPEG_BYTES, read_keyframe
from .protocol.errors import XiaomiError
from .protocol.tutk import TutkClient

LOG = logging.getLogger(__name__)


def has_concealment_field(jpeg):
  # A missing HEVC reference can decode successfully into neutral gray (~130)
  # with a few residual blocks or timestamp digits. Sample at JPEG 1/8 scale.
  with Image.open(BytesIO(jpeg)) as image:
    image.draft("RGB", (max(1, image.width // 8), max(1, image.height // 8)))
    sample = image.convert("RGB")
    neutral = sum(1 for r, g, b in sample.getdata()
                  if 123 <= min(r, g, b) and max(r, g, b) <= 137)
    return neutral >= 0.90 * sample.width * sample.height


class Preview:
  def __init__(self, pool, source):
    self.pool = pool
    self.source = source
    self.frame = None
    self.sequence = 0
    self.updated = 0.0
    self.changed = asyncio.Event()
    self.task = None
    self.client = None

  @property
  def active(self):
    return self.task is not None and not self.task.done() and not self.task.cancelling()

  def notify(self):
    self.changed.set()
    self.changed = asyncio.Event()

  def finished(self, task):
    if not task.cancelled() and (error := task.exception()) is not None:
      if isinstance(error, ExceptionGroup):
        error = error.exceptions[0]
      detail = str(error) if isinstance(error, XiaomiError) else type(error).__name__
      LOG.warning("%s preview interrupted (%s)", self.source, detail)
    if self.task is task:
      self.frame = None
      self.notify()

  async def next(self, after, *, start=True):
    if not self.active:
      if not start or (self.task is not None and not self.task.done()):
        raise ConnectionError("Preview unavailable")
      self.frame = None
      self.task = asyncio.create_task(self.run())
      self.task.add_done_callback(self.finished)
    task = self.task
    async with asyncio.timeout(35):
      while True:
        if task.done() or task.cancelling():
          raise ConnectionError("Preview unavailable")
        if self.frame is not None and self.sequence != after and monotonic() - self.updated <= 5:
          return self.sequence, self.frame
        await self.changed.wait()

  async def run(self):
    async with self.pool._locks[self.source]:
      device = self.pool.devices[self.source]
      provision = await self.pool.cloud.legacy_provision_ipc020(device)
      client = await TutkClient.connect(device.host, provision, quality="sd")
      self.client = client
      try:
        while True:
          try:
            await self.decode_stream(client)
          except* (asyncio.IncompleteReadError, BrokenPipeError, ConnectionResetError):
            self.frame = None
            self.notify()
            LOG.warning("%s decoder lost sync; waiting for a fresh keyframe", self.source)
      finally:
        self.client = None
        await client.close()

  async def decode_stream(self, client):
    async with asyncio.timeout(30):
      codec, first = await read_keyframe(client)
    launch = asyncio.create_task(asyncio.create_subprocess_exec(
      "ffmpeg", "-nostdin", "-xerror", "-err_detect", "explode", "-loglevel", "error", "-max_alloc", "67108864",
      "-probesize", "65536", "-analyzeduration", "100000",
      "-threads", "1", "-f", CODECS[codec],
      "-i", "pipe:0", "-an", "-filter_threads", "1",
      "-vf", "fps=3", "-threads", "1", "-q:v", "4", "-c:v", "mjpeg", "-f", "mpjpeg", "pipe:1",
      stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
      stderr=asyncio.subprocess.DEVNULL,
    ))
    try:
      proc = await asyncio.shield(launch)
    except asyncio.CancelledError:
      try:
        await self.stop_decoder(await launch)
      except OSError:
        pass
      raise
    try:
      async with asyncio.TaskGroup() as tasks:
        tasks.create_task(self.feed_decoder(client, proc, codec, first))
        tasks.create_task(self.read_frames(proc.stdout))
    finally:
      await self.stop_decoder(proc)

  @staticmethod
  async def stop_decoder(proc):
    if proc.returncode is None:
      try:
        proc.kill()
      except ProcessLookupError:
        pass
    await proc.communicate()

  @staticmethod
  async def feed_decoder(client, proc, codec, payload):
    while True:
      proc.stdin.write(payload)
      await proc.stdin.drain()
      packet = await client.read_video()
      if packet.codec != codec:
        raise ValueError("Preview codec changed")
      payload = packet.payload

  async def read_frames(self, stream):
    while True:
      async with asyncio.timeout(20):
        header = await stream.readuntil(b"\r\n\r\n")
        fields = dict(line.lower().split(b":", 1) for line in header.splitlines() if b":" in line)
        size = int(fields[b"content-length"])
        if not 0 < size <= MAX_JPEG_BYTES:
          raise ValueError("Invalid preview frame size")
        frame = await stream.readexactly(size)
      if has_concealment_field(frame):
        continue
      self.frame = frame
      self.sequence += 1
      self.updated = monotonic()
      self.notify()

  async def close(self, task=None):
    task = self.task if task is None else task
    if task is not None:
      if not task.done() and not task.cancelling():
        task.cancel()
      await asyncio.gather(task, return_exceptions=True)


async def broadcast(preview, broker, *, continuous=False):
  try:
    while True:
      await broker.preview_requested.wait()
      broker.preview_requested.clear()
      generation = broker.preview_generation
      sequence = -1
      pending = None
      next_frame = 0
      while (broker.client.is_connected() and broker.preview_generation == generation
             and (continuous or monotonic() < broker.preview_until)):
        remaining = 1 if continuous else broker.preview_until - monotonic()
        try:
          # Recheck leases and connection often without canceling the shared decoder.
          async with asyncio.timeout(min(1, max(0, remaining))):
            sequence, frame = await preview.next(sequence)
        except TimeoutError:
          continue
        except ConnectionError:
          await asyncio.sleep(2)
          continue
        if (not broker.client.is_connected() or generation != broker.preview_generation
            or (not continuous and monotonic() >= broker.preview_until)):
          break
        now = monotonic()
        if now >= next_frame and (pending is None or pending.is_published()):
          message = broker.client.publish(broker.topics.preview_frame, frame, qos=0, retain=False)
          if message.rc == mqtt.MQTT_ERR_SUCCESS:
            pending = message
            next_frame = now + 0.3
      await preview.close()
  finally:
    await preview.close()
