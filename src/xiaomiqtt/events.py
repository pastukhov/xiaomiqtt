"""Read and identify Xiaomi event records without exporting storage references."""

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from time import time
from uuid import uuid4
LOG = logging.getLogger(__name__)


def now_ms() -> int:
  return int(time() * 1000)


def iso_time(timestamp_ms: int) -> str:
  return datetime.fromtimestamp(timestamp_ms / 1000, timezone.utc).isoformat()


@dataclass(frozen=True)
class Event:
  source: str
  event_id: str
  event_type: str
  timestamp_ms: int
  original_type: str | int | list[str] | None = None

  def payload(self) -> dict:
    result = {
      "source": self.source,
      "event_id": self.event_id,
      "event_type": self.event_type,
      "occurred_at": iso_time(self.timestamp_ms),
      "received_at": iso_time(now_ms()),
    }
    if self.original_type is not None:
      result["xiaomi_event_type"] = self.original_type
    return result


def manual_event(source: str) -> Event:
  return Event(source, uuid4().hex, "snapshot_requested", now_ms())


def parse_timestamp(record: dict) -> int | None:
  value = record.get("createTime")
  if type(value) is int:
    return value
  if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 16:
    return int(value)
  return None


def safe_event_type(record: dict) -> str | int | list[str] | None:
  value = record.get("eventType", record.get("tags"))
  if type(value) is int:
    return value
  if isinstance(value, str) and len(value) <= 80 and value and all(
    char.isalnum() or char in "_- " for char in value
  ):
    return value
  if isinstance(value, list) and len(value) <= 16:
    types = [safe_event_type({"eventType": item}) for item in value if isinstance(item, str)]
    return [item for item in types if item is not None] or None
  return None


class EventPoller:
  def __init__(self, source: str, did: str, started_ms: int, overlap_ms: int, max_age_ms: int):
    self.source = source
    self.did = did
    self.started_ms = started_ms
    self.watermark = started_ms
    self.overlap_ms = overlap_ms
    self.max_age_ms = max_age_ms
    self.seen: dict[str, int] = {}

  async def poll(self, fetch, end_ms: int) -> list[Event]:
    oldest = max(self.started_ms, end_ms - self.max_age_ms)
    begin = max(oldest, self.watermark - self.overlap_ms)
    records = await fetch(begin, end_ms)
    self.seen = {key: stamp for key, stamp in self.seen.items() if stamp >= oldest}
    events = []
    for record in records:
      if not isinstance(record, dict):
        continue
      stamp = parse_timestamp(record)
      if stamp is None or stamp <= self.started_ms or not begin <= stamp <= end_ms:
        continue
      kind = safe_event_type(record)
      native_id = record.get("fileId") or record.get("eventId") or record.get("id")
      identity = [self.did, stamp, native_id if isinstance(native_id, (str, int)) else kind]
      event_id = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
      if event_id in self.seen:
        continue
      self.seen[event_id] = stamp
      events.append(Event(self.source, event_id, "xiaomi_camera_event", stamp, kind))
    self.watermark = end_ms
    return sorted(events, key=lambda event: event.timestamp_ms)


async def fetch_cloud_events(cloud, device, begin_ms: int, end_ms: int) -> list[dict]:
  """Read an overlapping bounded window from Xiaomi's China camera journal."""
  import base64

  import aiohttp

  from .protocol.crypto import b64, encrypt_cloud_request, rc4_drop1024
  from .protocol.errors import AuthenticationError, CloudError

  path = "/common/app/get/eventlist"
  credentials = cloud.credentials
  if not credentials.service_token:
    raise AuthenticationError("Xiaomi account is not authenticated")
  requested = {
    "did": device.did, "model": device.model, "doorBell": False,
    "eventType": "Default", "needMerge": True, "sortType": "DESC",
    "region": cloud.region.upper(), "language": "en", "beginTime": begin_ms,
    "endTime": end_ms, "limit": 50,
  }
  params, signed = encrypt_cloud_request(
    credentials.security, path, json.dumps(requested, separators=(",", ":")), method="GET",
  )
  params["ssecurity"] = b64(credentials.security)
  try:
    async with cloud.session.get(
      "https://business.smartcamera.api.io.mi.com" + path,
      params=params,
      cookies={
        "userId": credentials.user_id, "serviceToken": credentials.service_token,
        "yetAnotherServiceToken": credentials.service_token,
      },
      headers={"MIOT-ENCRYPT-ALGORITHM": "ENCRYPT-RC4", "User-Agent": cloud._user_agent},
      allow_redirects=False,
    ) as response:
      if response.status in (401, 403):
        raise AuthenticationError("Xiaomi camera journal requires sign-in")
      if response.status != 200:
        raise CloudError(f"Xiaomi camera journal HTTP {response.status}")
      raw = bytearray()
      async for chunk in response.content.iter_chunked(65536):
        raw.extend(chunk)
        if len(raw) > 2 * 1024 * 1024:
          raise CloudError("Xiaomi camera journal response exceeds size limit")
  except (aiohttp.ClientError, TimeoutError):
    raise CloudError("Cannot connect to Xiaomi camera journal") from None
  try:
    try:
      result = json.loads(raw)
    except ValueError:
      result = json.loads(rc4_drop1024(signed, base64.b64decode(raw, validate=True)))
  except ValueError:
    raise CloudError("Invalid Xiaomi camera journal response") from None
  if not isinstance(result, dict):
    raise CloudError("Unexpected Xiaomi camera journal response")
  code = result.get("code")
  if type(code) is int and code in (-10001, -10000, -10004, 3):
    raise AuthenticationError("Xiaomi camera journal requires sign-in")
  if code != 0:
    raise CloudError(f"Xiaomi camera journal rejected request (code {code if type(code) is int else 'unknown'})")
  data = result.get("data")
  if not isinstance(data, dict):
    raise CloudError("Xiaomi camera journal has no data object")
  records = data.get("thirdPartPlayUnits")
  if records is None:
    return []
  if not isinstance(records, list):
    raise CloudError("Unexpected Xiaomi camera journal records")
  if len(records) >= requested["limit"]:
    LOG.warning("Xiaomi camera journal reached the record limit for a polling window")
  return records
