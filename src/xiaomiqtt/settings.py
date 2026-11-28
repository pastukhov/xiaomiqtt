"""MIoT camera-control service for chuangmi.camera.ipc020 (spec revision 1)."""

import asyncio
import hashlib
import json
import logging
import re
from time import monotonic, time

from .mqtt import PublishError
from .protocol.errors import XiaomiError

LOG = logging.getLogger(__name__)
SETTINGS_INTERVAL = 60
SETTINGS_RETRY = 8
SETTINGS_MAX_AGE = SETTINGS_INTERVAL + 15
# PIID, allowed integer values (None means a strict JSON boolean).
PROPERTIES = {
  "on": (1, None),
  "night_shot": (2, (0, 1, 2)),
  "image_rollover": (3, (0, 180)),
  "time_watermark": (4, None),
  "wdr_mode": (5, None),
  "glimmer_full_color": (6, None),
  "recording_mode": (7, (1, 2, 3)),
  "motion_tracking": (8, None),
}


def valid_value(name, value):
  options = PROPERTIES[name][1]
  if options is None:
    return type(value) is bool
  return type(value) is int and value in options


def known_settings(values):
  return {name: value for name, value in values.items()
          if name in PROPERTIES and valid_value(name, value)}


def settings_fingerprint(values):
  canonical = json.dumps(values, sort_keys=True, separators=(",", ":"))
  return hashlib.sha256(canonical.encode()).hexdigest()


def unique_keys(pairs):
  obj = {}
  for key, value in pairs:
    if key in obj:
      raise ValueError("Duplicate key")
    obj[key] = value
  return obj


def address(device, name):
  return {"did": device.did, "siid": 2, "piid": PROPERTIES[name][0]}


def matches(row, addr):
  return isinstance(row, dict) and all(row.get(k) == v for k, v in addr.items())


async def read_state(cloud, device):
  addresses = {name: address(device, name) for name in PROPERTIES}
  rows = await cloud.request("/miotspec/prop/get", {"params": list(addresses.values())})
  if not isinstance(rows, list):
    raise ValueError("Invalid MIoT response")
  return {name: row["value"] for name, addr in addresses.items() for row in rows
          if matches(row, addr) and row.get("code") == 0 and valid_value(name, row.get("value"))}


async def set_property(cloud, device, name, value):
  addr = address(device, name)
  rows = await cloud.request("/miotspec/prop/set", {"params": [dict(addr, value=value)]}, retry=False)
  if isinstance(rows, list) and len(rows) == 1 and matches(rows[0], addr):
    return rows[0].get("code") in (0, 1)
  return False


class CameraSettings:
  def __init__(self, pool, broker):
    self.pool = pool
    self.broker = broker
    self.topic = broker.topics.settings
    self.source = broker.topics.source
    self.pan_requests = {}
    self.known = {}
    self.latest_observation = 0
    self.latest_status = "unavailable"
    self.publish_lock = asyncio.Lock()
    self.retry_requested = asyncio.Event()

  async def refresh(self):
    started = monotonic()
    device = self.pool.devices.get(self.source)
    try:
      state = await read_state(self.pool.cloud, device) if device else {}
    except (XiaomiError, ValueError, TimeoutError):
      await self.observe(started, {})
      raise
    await self.observe(started, state)
    return state

  async def observe(self, started, state):
    async with self.publish_lock:
      # A periodic read started before a later read cannot replace its freshness.
      if started < self.latest_observation:
        return
      self.latest_observation = started
      seed = getattr(self.broker, "settings_seed", {})
      self.known = known_settings(seed) | self.known | state
      if state:
        # During retained replay, a partial read cannot erase keys we have not seen yet.
        safe_to_retain = bool(seed) or self.known.keys() == PROPERTIES.keys()
        await self.broker.publish(self.topic, self.known, retain=safe_to_retain)
      status = "fresh" if state.keys() == PROPERTIES.keys() else "partial" if state else "unavailable"
      self.latest_status = status
      if status != "fresh":
        self.retry_requested.set()
      await self.broker.publish(self.topic + "/freshness", {
        "status": status, "checked_at": int(time()), "fresh": list(state),
        "values_id": settings_fingerprint(self.known),
      }, retain=True)

  async def command(self, received, payload):
    result = {"status": "invalid_command"}
    try:
      cmd = json.loads(payload, object_pairs_hook=unique_keys)
      if not isinstance(cmd, dict):
        return
      if "request_id" in cmd:
        ident = cmd.pop("request_id")
        if not isinstance(ident, str) or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", ident):
          return
        result["request_id"] = ident
      if "pan" in cmd:
        result["status"] = await self.pan(cmd, result.get("request_id"))
        return
      if len(cmd) != 1:
        return
      name, value = next(iter(cmd.items()))
      if name not in PROPERTIES or name == "motion_tracking" or not valid_value(name, value):
        return
      result["property"] = name
      if monotonic() - received > 30:
        result["status"] = "expired"
        return
      device = self.pool.devices.get(self.source)
      if device is None:
        result["status"] = "camera_unavailable"
        return
      if not await set_property(self.pool.cloud, device, name, value):
        result["status"] = "device_rejected"
        return
      result["status"] = "unconfirmed"
      for delay in (0, 1, 2):
        await asyncio.sleep(delay)
        state = await self.refresh()
        if name in state and state[name] == value:
          result["status"] = "confirmed"
          break
    except (ValueError, RecursionError):
      if "property" in result:
        result["status"] = "unconfirmed"
    except (XiaomiError, TimeoutError):
      result["status"] = "transport_error"
    finally:
      await self.broker.publish(self.topic + "/result", result)

  async def pan(self, command, ident):
    if (not ident or set(command) != {"pan", "expires_at"} or command["pan"] not in ("left", "right")
        or type(command["expires_at"]) is not int):
      return "invalid_command"
    now = time()
    self.pan_requests = {k: v for k, v in self.pan_requests.items() if v[0] > now}
    if ident in self.pan_requests:
      return self.pan_requests[ident][1]
    expires = command["expires_at"]
    if not now < expires <= now + 30:
      return "expired"
    preview = self.pool.previews.get(self.source)
    client = preview.client if preview and preview.active else None
    if client is None or not client.video_ready:
      return "camera_unavailable"
    if len(self.pan_requests) >= 128:
      return "busy"
    self.pan_requests[ident] = (expires, "unconfirmed")
    try:
      await client.pan_tilt(command["pan"])
    except (XiaomiError, OSError, TimeoutError):
      return "unconfirmed"
    self.pan_requests[ident] = (expires, "acknowledged")
    return "acknowledged"

  async def poll(self):
    while True:
      delay = SETTINGS_RETRY
      try:
        await self.broker.wait_ready()
        await self.refresh()
        if self.latest_status == "fresh":
          delay = SETTINGS_INTERVAL
      except (PublishError, XiaomiError, ValueError, TimeoutError) as error:
        LOG.warning("%s settings unavailable (%s)", self.source, type(error).__name__)
      self.retry_requested.clear()
      if delay == SETTINGS_INTERVAL:
        deadline = monotonic() + delay
        try:
          async with asyncio.timeout(delay):
            await self.retry_requested.wait()
        except TimeoutError:
          continue
        delay = max(0, min(SETTINGS_RETRY, deadline - monotonic()))
      await asyncio.sleep(delay)

  async def commands(self):
    while True:
      item = await self.broker.commands.get()
      try:
        await self.command(*item)
      except PublishError as error:
        LOG.warning("%s settings result unavailable (%s)", self.source, type(error).__name__)

  async def run(self):
    async with asyncio.TaskGroup() as tasks:
      tasks.create_task(self.poll())
      tasks.create_task(self.commands())
