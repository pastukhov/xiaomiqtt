"""Load local configuration and validate camera and MQTT identifiers."""

import ipaddress
import json
import os
import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit


SOURCE = re.compile(r"[a-zA-Z0-9_-]{1,64}")
DEVICE_SOURCE = re.compile(r"cam-[a-f0-9]{12}")
Box = tuple[float, float, float, float]
MAX_IGNORE_BOXES = 16


@dataclass(frozen=True)
class Config:
  credentials: Path
  cameras: dict[str, str]
  mqtt_host: str
  mqtt_port: int
  mqtt_tls: bool
  mqtt_username: str | None = field(repr=False)
  mqtt_password: str | None = field(repr=False)
  preview: bool = False
  settings: bool = False
  prefix: str = ""
  poll_interval: float = 5
  event_overlap: int = 30
  max_event_age: int = 120
  queue_size: int = 4
  queue_max_age: float = 15
  capture_timeout: float = 55
  home_assistant: bool = False
  home_assistant_bridge_status_topic: str = ""
  auto_discover: bool = False
  discovery_interval: float = 60.0
  journal_events: bool = True


@dataclass(frozen=True)
class DetectionConfig:
  sources: tuple[str, ...]
  pyramid_url: str
  mqtt_host: str = "localhost"
  mqtt_port: int = 1883
  mqtt_tls: bool = False
  mqtt_username: str | None = field(default=None, repr=False)
  mqtt_password: str | None = field(default=None, repr=False)
  prefix: str = ""
  pixel_delta: int = 20
  changed_fraction: float = 0.02
  consecutive_pairs: int = 2
  retry_interval: float = 1.0
  quiet_period: float = 10.0
  frame_max_age: float = 5.0
  stream_gap: float = 2.0
  request_timeout: float = 3.0
  max_jpeg_bytes: int = 2 * 1024 * 1024
  max_image_pixels: int = 4 * 1024 * 1024
  negative_examples: dict[str, Path] = field(default_factory=dict)
  ignore_boxes: dict[str, tuple[Box, ...]] = field(default_factory=dict)


def number(section: dict, key: str, default, low, high):
  value = section.get(key, default)
  if type(value) not in (int, float) or not low <= value <= high:
    raise ValueError(f"Invalid configuration value for {key}")
  if type(default) is int and type(value) is not int:
    raise ValueError(f"Expected an integer for {key}")
  return value


def mqtt_connection(mqtt: dict) -> dict:
  prefix = mqtt.get("topic_prefix", "")
  if not isinstance(prefix, str) or prefix and not re.fullmatch(r"[\w-]+(?:/[\w-]+)*", prefix):
    raise ValueError("Invalid MQTT topic prefix")
  host = os.environ.get("XIAOMIQTT_MQTT_HOST", mqtt.get("host", "localhost"))
  tls = mqtt.get("tls", False)
  if "XIAOMIQTT_MQTT_TLS" in os.environ:
    tls = {"true": True, "1": True, "false": False, "0": False}.get(os.environ["XIAOMIQTT_MQTT_TLS"].lower())
  if not isinstance(host, str) or not host or any(c.isspace() for c in host) or type(tls) is not bool:
    raise ValueError("Invalid MQTT host or TLS setting")
  if "XIAOMIQTT_MQTT_PORT" in os.environ:
    raw = os.environ["XIAOMIQTT_MQTT_PORT"]
    if not re.fullmatch(r"[0-9]{1,5}", raw):
      raise ValueError("Invalid XIAOMIQTT_MQTT_PORT")
    mqtt = {**mqtt, "port": int(raw)}
  return {
    "mqtt_host": host,
    "mqtt_port": number(mqtt, "port", 8883 if tls else 1883, 1, 65535),
    "mqtt_tls": tls,
    "mqtt_username": os.environ.get("XIAOMIQTT_MQTT_USERNAME"),
    "mqtt_password": os.environ.get("XIAOMIQTT_MQTT_PASSWORD"),
    "prefix": f"{prefix}/" if prefix else "",
  }


def load_ignore_boxes(table: object, sources: list[str]) -> dict[str, tuple[Box, ...]]:
  if (not isinstance(table, dict) or any(not SOURCE.fullmatch(s) for s in table)
      or (sources and set(table) - set(sources))):
    raise ValueError("detection.ignore_boxes must be a table keyed by configured sources")
  ignored = {}
  for source, boxes in table.items():
    key = f"detection.ignore_boxes.{source}"
    if not isinstance(boxes, list) or len(boxes) > MAX_IGNORE_BOXES:
      raise ValueError(f"{key} must contain at most {MAX_IGNORE_BOXES} boxes")
    normalized = []
    for box in boxes:
      if (not isinstance(box, list) or len(box) != 4
          or not all(type(coordinate) in (int, float) for coordinate in box)):
        raise ValueError(f"{key} boxes must contain four numbers in xyxy order")
      left, top, right, bottom = box
      if not (0 <= left < right <= 1 and 0 <= top < bottom <= 1):
        raise ValueError(f"{key} boxes must have positive area and coordinates within 0–1")
      normalized.append((left, top, right, bottom))
    ignored[source] = tuple(normalized)
  return ignored


def camera_selectors(data: dict) -> dict[str, str]:
  camera_section = data.get("cameras", {})
  if "XIAOMIQTT_CAMERAS" in os.environ:
    try:
      camera_section = json.loads(os.environ["XIAOMIQTT_CAMERAS"])
    except (ValueError, RecursionError):
      raise ValueError("XIAOMIQTT_CAMERAS must be a JSON object") from None
  if not isinstance(camera_section, dict):
    raise ValueError("Expected a camera source-to-address mapping")
  cameras = {}
  for source, host in camera_section.items():
    if not SOURCE.fullmatch(source) or not isinstance(host, str):
      raise ValueError("Invalid camera source or address")
    if DEVICE_SOURCE.fullmatch(host):
      cameras[source] = host
      continue
    try:
      ip = ipaddress.IPv4Address(host)
    except ValueError:
      raise ValueError("Expected a camera IPv4 address or a stable ID from discover") from None
    if ip.is_unspecified or ip.is_multicast or ip.is_loopback or int(ip) == 0xFFFFFFFF:
      raise ValueError("Invalid camera IPv4 address")
    cameras[source] = str(ip)
  if len(set(cameras.values())) != len(cameras):
    raise ValueError("Camera addresses must be unique")
  return cameras


def load_detection_config(path: Path) -> DetectionConfig:
  with path.open("rb") as stream:
    data = tomllib.load(stream)
  detection = data.get("detection", {})
  mqtt = data.get("mqtt", {})
  if not isinstance(detection, dict) or not isinstance(mqtt, dict):
    raise ValueError("Expected [detection] and [mqtt] configuration tables")
  sources = detection.get("sources")
  if sources is None:
    cameras = camera_selectors(data)
    account = data.get("xiaomi", {})
    if not isinstance(cameras, dict) or not isinstance(account, dict):
      raise ValueError("Expected [cameras] and [xiaomi] tables")
    sources = [] if account.get("auto_discover", not cameras) else list(cameras)
  elif sources == []:
    raise ValueError("Explicit detection.sources cannot be empty")
  if (not isinstance(sources, list) or len(sources) > 32
      or not all(isinstance(source, str) and SOURCE.fullmatch(source) for source in sources)
      or len(set(sources)) != len(sources)):
    raise ValueError("Configure 1–32 unique detection.sources or camera names")
  url = os.environ.get("XIAOMIQTT_PYRAMID_URL", detection.get("pyramid_url"))
  if not isinstance(url, str) or any(char.isspace() for char in url):
    raise ValueError("Invalid detection.pyramid_url")
  try:
    parsed = urlsplit(url)
    port = parsed.port
  except ValueError:
    raise ValueError("Invalid detection.pyramid_url") from None
  if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username is not None
      or parsed.path != "/detect" or parsed.query or parsed.fragment or port == 0):
    raise ValueError("detection.pyramid_url must be an HTTP(S) /detect URL")
  examples = detection.get("negative_examples", {})
  if (not isinstance(examples, dict) or
      any(not SOURCE.fullmatch(k) or (sources and k not in sources) or
          not isinstance(v, str) or not v.strip() for k, v in examples.items())):
    raise ValueError("detection.negative_examples must map camera names to directories")
  return DetectionConfig(
    tuple(sources), url, **mqtt_connection(mqtt),
    pixel_delta=number(detection, "pixel_delta", 20, 1, 255),
    changed_fraction=number(detection, "changed_fraction", 0.02, 0.001, 1),
    consecutive_pairs=number(detection, "consecutive_pairs", 2, 1, 10),
    retry_interval=number(detection, "retry_interval", 1.0, 0.1, 60),
    quiet_period=number(detection, "quiet_period", 10.0, 1, 3600),
    frame_max_age=number(detection, "frame_max_age", 5.0, 0.5, 30),
    stream_gap=number(detection, "stream_gap", 2.0, 0.5, 60),
    request_timeout=number(detection, "request_timeout", 3.0, 0.1, 30),
    max_jpeg_bytes=number(detection, "max_jpeg_bytes", 2 * 1024 * 1024, 1024, 4 * 1024 * 1024),
    max_image_pixels=number(detection, "max_image_pixels", 4 * 1024 * 1024, 1024, 16 * 1024 * 1024),
    negative_examples={k: path.parent / v for k, v in examples.items()},
    ignore_boxes=load_ignore_boxes(detection.get("ignore_boxes", {}), sources),
  )


def load_config(path: Path) -> Config:
  with path.open("rb") as stream:
    data = tomllib.load(stream)
  account = data.get("xiaomi", {})
  mqtt = data.get("mqtt", {})
  if not isinstance(account, dict) or not isinstance(mqtt, dict):
    raise ValueError("Expected configuration tables")
  journal_events = account.get("journal_events", True)
  if type(journal_events) is not bool:
    raise ValueError("xiaomi.journal_events must be a boolean")
  credentials = account.get("credentials", "login.json")
  if not isinstance(credentials, str) or not credentials:
    raise ValueError("Invalid Xiaomi credentials path")
  cameras = camera_selectors(data)
  auto_discover = account.get("auto_discover", not cameras)
  if type(auto_discover) is not bool:
    raise ValueError("xiaomi.auto_discover must be a boolean")
  if not cameras and not auto_discover:
    raise ValueError("Configure at least one camera with a unique address")
  connection = mqtt_connection(mqtt)
  preview = mqtt.get("preview", False)
  if type(preview) is not bool:
    raise ValueError("mqtt.preview must be a boolean")
  settings = mqtt.get("settings", False)
  if type(settings) is not bool:
    raise ValueError("mqtt.settings must be a boolean")
  home_assistant = mqtt.get("home_assistant", False)
  if type(home_assistant) is not bool:
    raise ValueError("mqtt.home_assistant must be a boolean")
  if home_assistant and not preview:
    raise ValueError("mqtt.home_assistant requires mqtt.preview")
  bridge_status_topic = mqtt.get("home_assistant_bridge_status_topic", "")
  if (not isinstance(bridge_status_topic, str) or any(c in bridge_status_topic for c in ("+", "#", "\0"))
      or len(bridge_status_topic.encode()) > 65535):
    raise ValueError("mqtt.home_assistant_bridge_status_topic must be an exact MQTT topic")
  overlap = number(data, "event_overlap", 30, 1, 3600)
  max_age = number(data, "max_event_age", 120, overlap, 3600)
  return Config(
    credentials=path.parent / Path(credentials).expanduser(),
    cameras=cameras,
    auto_discover=auto_discover,
    journal_events=journal_events,
    discovery_interval=number(account, "discovery_interval", 60.0, 5, 3600),
    **connection,
    preview=preview,
    settings=settings,
    home_assistant=home_assistant,
    home_assistant_bridge_status_topic=bridge_status_topic,
    poll_interval=number(data, "poll_interval", 5.0, 1, 3600),
    event_overlap=overlap,
    max_event_age=max_age,
    queue_size=number(data, "queue_size", 4, 1, 100),
    queue_max_age=number(data, "queue_max_age", 15.0, 1, 3600),
    capture_timeout=number(data, "capture_timeout", 55.0, 5, 120),
  )
