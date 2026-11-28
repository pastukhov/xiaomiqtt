"""Queue, correlate and publish camera snapshot work."""

import asyncio
import base64
import logging
from dataclasses import dataclass
from time import monotonic

from .config import SOURCE
from .events import Event

LOG = logging.getLogger(__name__)


def topic_source(topic: str, prefix: str, suffix: str) -> str | None:
  base = prefix + "xiaomi/"
  if not topic.startswith(base) or not topic.endswith(suffix):
    return None
  source = topic[len(base):-len(suffix)]
  return source if SOURCE.fullmatch(source) else None


@dataclass(frozen=True)
class Topics:
  source: str
  prefix: str = ""

  @property
  def event(self) -> str:
    return f"{self.prefix}xiaomi/{self.source}/event"

  @property
  def status(self) -> str:
    return f"{self.prefix}xiaomi/{self.source}/status"

  @property
  def preview(self) -> str:
    return f"{self.prefix}xiaomi/{self.source}/preview"

  @property
  def preview_frame(self) -> str:
    return self.preview + "/frame"

  @property
  def settings(self) -> str:
    return f"{self.prefix}xiaomi/{self.source}/settings"

  @property
  def image(self) -> str:
    return f"{self.prefix}yaic/input/{self.source}/image"


class SnapshotWorker:
  def __init__(self, topics: Topics, publish, snapshot, queue_size: int, max_queue_age: float):
    self.topics = topics
    self.publish = publish
    self.snapshot = snapshot
    self.queue: asyncio.Queue[tuple[float, Event]] = asyncio.Queue(queue_size)
    self.max_queue_age = max_queue_age

  async def unavailable(self, event: Event, reason: str) -> None:
    result = event.payload()
    result.update(event_type="snapshot_unavailable", reason=reason)
    LOG.warning("%s snapshot_unavailable %s", event.source, reason)
    await self.publish(self.topics.event, result)

  async def submit(self, event: Event) -> None:
    await self.publish(self.topics.event, event.payload())
    try:
      self.queue.put_nowait((monotonic(), event))
    except asyncio.QueueFull:
      await self.unavailable(event, "queue_full")

  async def run_next(self) -> bool:
    queued, event = await self.queue.get()
    try:
      if monotonic() - queued > self.max_queue_age:
        await self.unavailable(event, "snapshot_job_expired")
        return False
      try:
        image = await self.snapshot(event.source)
      except asyncio.CancelledError:
        await self.unavailable(event, "shutdown")
        raise
      except Exception as exc:
        LOG.warning("%s capture failed (%s)", event.source, type(exc).__name__)
        await self.unavailable(event, "capture_failed")
        return False
      await self.publish(self.topics.image, {
        "device": event.source,
        "event_id": event.event_id,
        "image_b64": base64.b64encode(image).decode("ascii"),
      })
      return True
    finally:
      self.queue.task_done()

  async def drain(self) -> None:
    while not self.queue.empty():
      _, event = self.queue.get_nowait()
      try:
        await self.unavailable(event, "shutdown")
      finally:
        self.queue.task_done()
