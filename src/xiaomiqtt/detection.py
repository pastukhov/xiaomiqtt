"""Find moving scenes locally and send only selected preview frames to Pyramid."""

import asyncio
import base64
import json
import logging
from dataclasses import dataclass
from io import BytesIO
from threading import Lock
from time import monotonic
from uuid import uuid4

import aiohttp
from PIL import Image, ImageChops

from .appearance import NegativeExamples
from .config import Box, DetectionConfig
from .events import Event
from .gateway import Topics
from .mqtt import PublishError

LOG = logging.getLogger(__name__)
SAMPLE_SIZE = (96, 54)
MAX_RESPONSE_BYTES = 32 * 1024
IGNORE_BOX_IOU = 0.6


@dataclass(frozen=True)
class Frame:
  jpeg: bytes
  received: float
  timestamp_ms: int
  connection: object


class FrameInbox:
  """Bound the MQTT thread handoff to one JPEG per source and one wakeup."""

  def __init__(self, loop):
    self._loop = loop
    self._lock = Lock()
    self._frames: dict[str, Frame] = {}
    self._ready = asyncio.Event()

  def offer(self, source: str, frame: Frame) -> None:
    with self._lock:
      if len(self._frames) >= 32 and source not in self._frames:
        return
      if not self._frames:
        self._loop.call_soon_threadsafe(self._ready.set)
      self._frames[source] = frame

  async def take(self) -> dict[str, Frame]:
    await self._ready.wait()
    with self._lock:
      frames, self._frames = self._frames, {}
      self._ready.clear()
    return frames


@dataclass(frozen=True)
class Sample:
  frame: Frame
  size: tuple[int, int]
  gray: Image.Image


def sample_jpeg(frame: Frame, max_pixels: int) -> Sample | None:
  if not frame.jpeg.startswith(b"\xff\xd8") or not frame.jpeg.endswith(b"\xff\xd9"):
    return None
  try:
    with Image.open(BytesIO(frame.jpeg), formats=("JPEG",)) as image:
      width, height = image.size
      if width < 1 or height < 1 or width * height > max_pixels:
        return None
      gray = image.convert("L").resize(SAMPLE_SIZE, Image.Resampling.BOX)
      return Sample(frame, image.size, gray)
  except (OSError, ValueError, Image.DecompressionBombError):
    return None


class PyramidError(Exception):
  """Pyramid did not return a usable detection result."""


def valid_box(box, size: tuple[int, int]) -> bool:
  if not isinstance(box, dict):
    return False
  confidence = box.get("confidence")
  coords = box.get("xyxy")
  if (type(confidence) not in (int, float) or not 0 <= confidence <= 1
      or not isinstance(coords, list) or len(coords) != 4
      or not all(type(coordinate) in (int, float) for coordinate in coords)):
    return False
  left, top, right, bottom = coords
  width, height = size
  return 0 <= left < right <= width and 0 <= top < bottom <= height


def box_iou(box: Box, other: Box) -> float:
  left, top, right, bottom = box
  other_left, other_top, other_right, other_bottom = other
  intersection_width = max(0, min(right, other_right) - max(left, other_left))
  intersection_height = max(0, min(bottom, other_bottom) - max(top, other_top))
  intersection = intersection_width * intersection_height
  if not intersection:
    return 0
  area = (right - left) * (bottom - top)
  other_area = (other_right - other_left) * (other_bottom - other_top)
  return intersection / (area + other_area - intersection)


def ignored_box(coords: list, size: tuple[int, int], ignored: tuple[Box, ...]) -> bool:
  left, top, right, bottom = coords
  width, height = size
  box = (left / width, top / height, right / width, bottom / height)
  return any(box_iou(box, other) >= IGNORE_BOX_IOU for other in ignored)


class Pyramid:
  def __init__(self, session: aiohttp.ClientSession, url: str, timeout: float):
    self.session = session
    self.url = url
    self.timeout = aiohttp.ClientTimeout(total=timeout)

  async def detect(self, jpeg: bytes, size: tuple[int, int]) -> list[dict]:
    try:
      async with self.session.post(
        self.url, data=jpeg, headers={"Content-Type": "image/jpeg"},
        timeout=self.timeout, allow_redirects=False,
      ) as response:
        if response.status != 200:
          raise PyramidError(f"HTTP {response.status}")
        data = bytearray()
        async for chunk in response.content.iter_chunked(4096):
          data.extend(chunk)
          if len(data) > MAX_RESPONSE_BYTES:
            raise PyramidError("response exceeds size limit")
    except (aiohttp.ClientError, TimeoutError) as error:
      raise PyramidError(type(error).__name__) from None
    try:
      boxes = json.loads(data)
    except (ValueError, RecursionError):
      raise PyramidError("invalid JSON") from None
    if not isinstance(boxes, list) or not all(valid_box(box, size) for box in boxes):
      raise PyramidError("invalid detection boxes")
    return boxes


@dataclass
class CameraMotion:
  previous: Sample | None = None
  candidate: Sample | None = None
  stream: int = 0
  moving_pairs: int = 0
  last_motion: float = -float("inf")
  episode: int = 0
  confirmed: bool = False
  last_checked: float = -float("inf")
  next_check: float = 0
  next_error_log: float = 0


@dataclass
class Pending:
  event: dict
  frame: Frame
  deadline: float
  event_sent: bool = False
  retry_at: float = 0


class Detector:
  def __init__(self, config: DetectionConfig, pyramid, broker, *, clock=monotonic):
    self.config = config
    self.pyramid = pyramid
    self.broker = broker
    self.clock = clock
    self.motion = {source: CameraMotion() for source in config.sources}
    self.topics = {source: Topics(source, config.prefix) for source in config.sources}
    self.pending: dict[str, Pending] = {}
    self.next_source = 0
    self.examples = {s: NegativeExamples(p) for s, p in config.negative_examples.items()}
    self.motion_pixels = config.changed_fraction * SAMPLE_SIZE[0] * SAMPLE_SIZE[1]

  def is_live(self, frame: Frame) -> bool:
    return (self.broker.connection is frame.connection
            and self.clock() < frame.received + self.config.frame_max_age)

  async def ingest(self, source: str, frame: Frame) -> None:
    if not self.is_live(frame) or not 0 < len(frame.jpeg) <= self.config.max_jpeg_bytes:
      return
    sample = await asyncio.to_thread(sample_jpeg, frame, self.config.max_image_pixels)
    if sample is None or not self.is_live(frame):
      return
    if source not in self.motion:
      if self.config.sources:
        return
      if len(self.motion) >= 32:
        idle = next((s for s, state in self.motion.items() if s not in self.pending and state.previous
                     and self.clock() - state.previous.frame.received > self.config.quiet_period
                     + self.config.frame_max_age), None)
        if idle is None:
          return
        del self.motion[idle], self.topics[idle]
      self.motion[source] = CameraMotion()
      self.topics[source] = Topics(source, self.config.prefix)
    state = self.motion[source]
    previous = state.previous
    new_session = previous is None or previous.frame.connection is not frame.connection
    if not new_session and frame.received <= previous.frame.received:
      return
    state.previous = sample
    if new_session:
      LOG.info("%s live preview received (%dx%d)", source, *sample.size)
    if (new_session or sample.size != previous.size
        or frame.received - previous.frame.received >= self.config.stream_gap):
      state.stream += 1
      state.candidate = None
      state.moving_pairs = 0
      return
    histogram = ImageChops.difference(sample.gray, previous.gray).histogram()
    if sum(histogram[self.config.pixel_delta:]) < self.motion_pixels:
      state.moving_pairs = 0
      return
    state.moving_pairs += 1
    if state.moving_pairs < self.config.consecutive_pairs:
      return
    if frame.received - state.last_motion >= self.config.quiet_period:
      state.episode += 1
      state.confirmed = False
    state.last_motion = frame.received
    state.candidate = sample

  async def check_once(self) -> bool:
    now = self.clock()
    sources = self.config.sources or tuple(self.motion)
    for offset in range(len(sources)):
      index = (self.next_source + offset) % len(sources)
      source = sources[index]
      state = self.motion[source]
      sample = state.candidate
      if (sample is None or state.confirmed or source in self.pending
          or now < state.next_check or sample.frame.received <= state.last_checked
          or now - state.previous.frame.received >= self.config.stream_gap
          or not self.is_live(sample.frame)):
        continue
      self.next_source = (index + 1) % len(sources)
      state.last_checked = sample.frame.received
      state.next_check = now + self.config.retry_interval
      await self.check(source, state, sample)
      return True
    return False

  async def check(self, source: str, state: CameraMotion, sample: Sample) -> None:
    frame = sample.frame
    episode = state.episode
    stream = state.stream
    deadline = frame.received + self.config.frame_max_age
    try:
      async with asyncio.timeout(deadline - self.clock()):
        people = await self.pyramid.detect(frame.jpeg, sample.size)
        if people and source in self.examples:
          if not await self.examples[source].contains_person(frame.jpeg, people, self.pyramid):
            return
    except (PyramidError, TimeoutError) as error:
      now = self.clock()
      if now >= state.next_error_log:
        state.next_error_log = now + 30
        LOG.warning("%s Pyramid detection failed (%s)", source, str(error) or "frame expired")
      return
    if (not people or not self.is_live(frame) or state.episode != episode or state.stream != stream
        or self.clock() - state.previous.frame.received >= self.config.stream_gap):
      return
    ignored = self.config.ignore_boxes.get(source, ())
    if ignored and all(ignored_box(person["xyxy"], sample.size, ignored) for person in people):
      return
    event = Event(source, uuid4().hex, "person_detected", frame.timestamp_ms).payload()
    event["device"] = source
    state.confirmed = True
    self.pending[source] = Pending(event, frame, deadline)
    LOG.info("%s person detected event_id=%s", source, event["event_id"])

  async def publish_once(self) -> bool:
    now = self.clock()
    for source, pending in list(self.pending.items()):
      if now >= pending.deadline:
        self.pending.pop(source)
        LOG.warning("%s person publication expired event_id=%s", source, pending.event["event_id"])
        continue
      if self.broker.connection is None or now < pending.retry_at:
        continue
      topics = self.topics[source]
      try:
        if not pending.event_sent:
          await self.broker.publish(topics.event, pending.event, pending.deadline)
          pending.event_sent = True
        image = {
          "source": source,
          "device": source,
          "event_id": pending.event["event_id"],
          "image_b64": base64.b64encode(pending.frame.jpeg).decode("ascii"),
        }
        await self.broker.publish(topics.image, image, pending.deadline)
      except PublishError as error:
        pending.retry_at = self.clock() + self.config.retry_interval
        LOG.warning("%s person publication unconfirmed event_id=%s (%s)",
                    source, pending.event["event_id"], error)
        self.pending.pop(source)
        self.pending[source] = pending
      else:
        self.pending.pop(source)
        LOG.info("%s person published event_id=%s", source, pending.event["event_id"])
      return True
    return False

  async def run(self, inbox: FrameInbox) -> None:
    async def receive():
      while True:
        for source, frame in (await inbox.take()).items():
          await self.ingest(source, frame)

    async def work(step):
      while True:
        if not await step():
          await asyncio.sleep(0.1)

    async with asyncio.TaskGroup() as tasks:
      tasks.create_task(receive())
      tasks.create_task(work(self.check_once))
      tasks.create_task(work(self.publish_once))
