"""Acquire one fresh JPEG from an authenticated ipc020 camera."""

import asyncio
from collections import Counter
from hashlib import sha256
from ipaddress import IPv4Address
import json
import logging
import os
import re
import tempfile
from pathlib import Path

from .protocol.cloud import CameraDevice, XiaomiCloud
from .protocol.errors import AuthenticationError, TransportError
from .protocol.tutk import TutkClient

MODEL = "chuangmi.camera.ipc020"
MAX_VIDEO_BYTES = 16 * 1024 * 1024
MAX_JPEG_BYTES = 4 * 1024 * 1024
LOG = logging.getLogger(__name__)
ANNEX_B = re.compile(rb"\x00\x00\x00?\x01")
PARAMETER_TYPES = {4: (7, 8), 5: (32, 33, 34)}
KEY_TYPES = {4: {5}, 5: set(range(16, 22))}
CODECS = {4: "h264", 5: "hevc"}


def camera_display_name(source: str) -> str:
  return f"Xiaomi {MODEL} · {source}"


def device_source(device: CameraDevice) -> str:
  return "cam-" + sha256(device.did.encode()).hexdigest()[:12]


def match_camera(devices: list[CameraDevice], host: str) -> CameraDevice | None:
  matches = [device for device in devices if device.host == host and device.model == MODEL]
  return matches[0] if len(matches) == 1 else None


async def authenticate(cloud: XiaomiCloud, credentials: Path) -> None:
  try:
    saved = json.loads(credentials.read_text(encoding="utf-8"))
    user = str(saved.get("userId") or saved.get("user_id") or "")
    token = saved.get("passToken") or saved.get("pass_token")
    if not user or not isinstance(token, str) or not token:
      raise ValueError
  except (OSError, ValueError, AttributeError):
    raise AuthenticationError("Cannot read Xiaomi credentials. Run the login command.") from None
  await cloud.login_with_token(user, token)


def atomic_write(path: Path, data: bytes) -> None:
  with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as part:
    try:
      part.write(data)
      part.close()
      os.replace(part.name, path)
    finally:
      Path(part.name).unlink(missing_ok=True)


async def decode_jpeg(raw: Path, frame: Path, codec: str) -> bytes:
  process = await asyncio.create_subprocess_exec(
    "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error",
    "-max_alloc", str(64 * 1024 * 1024), "-threads", "1", "-f", codec, "-i", str(raw),
    "-map", "0:v:0", "-an", "-filter_threads", "1", "-frames:v", "1",
    "-threads", "1", "-c:v", "mjpeg", "-q:v", "2", "-fs", str(MAX_JPEG_BYTES),
    "-f", "image2", "-update", "1", str(frame),
    stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
  )
  try:
    if await process.wait():
      raise ValueError("FFmpeg failed to decode camera video")
  finally:
    if process.returncode is None:
      try:
        process.kill()
      except ProcessLookupError:
        pass
      await process.wait()
  if not frame.is_file():
    raise ValueError("FFmpeg produced no JPEG")
  with frame.open("rb") as src:
    data = src.read(MAX_JPEG_BYTES + 1)
  if len(data) > MAX_JPEG_BYTES or not data.startswith(b"\xff\xd8") or not data.endswith(b"\xff\xd9"):
    raise ValueError("FFmpeg produced an invalid or oversized JPEG")
  return data


class CameraPool:
  def __init__(
    self, cloud: XiaomiCloud, hosts: dict[str, str], timeout: float = 55, credentials: Path | None = None,
    *, auto_discover: bool = False,
  ):
    self.cloud = cloud
    self.hosts = hosts.copy()
    self.auto_discover = auto_discover
    self.timeout = timeout
    self.credentials = credentials
    self.previews = {}
    self._auth_lock = asyncio.Lock()
    self.devices: dict[str, CameraDevice] = {}
    self._locks = {source: asyncio.Lock() for source in hosts}

  async def refresh_authorization(self) -> None:
    if self.credentials is None:
      raise AuthenticationError("No Xiaomi credentials configured")
    # Refresh separately so concurrent cloud requests retain valid session state.
    previous = self.cloud.credentials
    async with self._auth_lock:
      if self.cloud.credentials is previous:
        renewed = XiaomiCloud(self.cloud.session, self.cloud.region)
        await authenticate(renewed, self.credentials)
        self.cloud.credentials = renewed.credentials

  async def discover(self) -> None:
    inventory = await self.cloud.devices()
    cameras = [d for d in inventory if d.model == MODEL]
    addresses = Counter(d.host for d in cameras)
    aliases = {selector: source for source, selector in self.hosts.items()}
    found = {}
    for device in cameras:
      if addresses[device.host] != 1:
        continue
      try:
        ip = IPv4Address(device.host)
      except ValueError:
        continue
      if ip.is_loopback or ip.is_multicast or ip.is_unspecified or ip.is_reserved:
        continue
      stable = device_source(device)
      source = aliases.get(stable) or aliases.get(device.host)
      if source is None:
        if not self.auto_discover or not ip.is_private or ip.is_link_local or stable in self.hosts:
          continue
        source = stable
      found[source] = device
    self.devices = found
    for source in found:
      self._locks.setdefault(source, asyncio.Lock())

  async def snapshot(self, source: str) -> bytes:
    if source not in self.hosts and source not in self.devices:
      raise ValueError("Unknown camera source")
    preview = self.previews.get(source)
    async with asyncio.timeout(self.timeout):
      return await self._snapshot(source, preview)

  async def _snapshot(self, source, preview):
    if preview and preview.active:
      preview_task = preview.task
      try:
        _, frame = await preview.next(preview.sequence, start=False)
        return frame
      except (ConnectionError, TimeoutError):
        await preview.close(preview_task)
    async with self._locks[source]:
      device = self.devices.get(source)
      if device is None:
        raise ValueError("Camera missing from Xiaomi inventory or has unsupported model")
      with tempfile.TemporaryDirectory() as work:
        raw = Path(work) / "video"
        for attempt in range(2):
          codec = await self._record(source, device, raw)
          frame = Path(work) / "frame.jpg"
          try:
            return await decode_jpeg(raw, frame, codec)
          except ValueError:
            if attempt:
              raise
            frame.unlink(missing_ok=True)
            LOG.warning("%s video decode failed, retrying", source)

  async def _record(self, source: str, device: CameraDevice, raw: Path) -> str:
    for attempt in range(3):
      provision = await self.cloud.legacy_provision_ipc020(device)
      try:
        client = await TutkClient.connect(device.host, provision)
        break
      except TransportError as error:
        if str(error) != "TUTK lan_discovery timed out" or attempt == 2:
          raise
        LOG.warning("%s TUTK discovery timed out, retrying", source)
        await asyncio.sleep(2)
    try:
      async with asyncio.timeout(30):
        with raw.open("wb") as target:
          codec, payload = await read_keyframe(client)
          target.write(payload)
          return CODECS[codec]
    finally:
      await client.close()


async def read_keyframe(client):
  """Read through inter frames until a self-contained Annex B keyframe."""
  parameters: dict[int, bytes] = {}
  codec = None
  while True:
    packet = await client.read_video()
    if codec != packet.codec:
      codec = packet.codec
      parameters.clear()
    starts = ANNEX_B.finditer(packet.payload)
    start = next(starts, None)
    while start is not None and start.end() < len(packet.payload):
      following = next(starts, None)
      header = packet.payload[start.end()]
      kind = header & 31 if codec == 4 else (header >> 1) & 63
      if kind in PARAMETER_TYPES[codec]:
        end = following.start() if following else len(packet.payload)
        parameters[kind] = packet.payload[start.start():end]
      if kind in KEY_TYPES[codec] and all(p in parameters for p in PARAMETER_TYPES[codec]):
        payload = packet.payload[start.start():]
        config = [parameters[p] for p in PARAMETER_TYPES[codec]]
        if len(payload) + sum(map(len, config)) > MAX_VIDEO_BYTES:
          raise ValueError("Camera video exceeds capture size limit")
        return codec, b"".join([*config, payload])
      start = following
