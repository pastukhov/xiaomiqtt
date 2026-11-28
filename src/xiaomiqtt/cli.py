"""Command-line entry points for Xiaomi snapshots and Xiaomi-to-MQTT."""

import argparse
import asyncio
import logging
import os
import signal
from functools import partial
from pathlib import Path

import aiohttp

from .camera import CameraPool, atomic_write, authenticate
from .config import Config, DetectionConfig, load_config, load_detection_config
from .events import EventPoller, fetch_cloud_events, manual_event, now_ms
from .gateway import SnapshotWorker, Topics
from .protocol.cloud import XiaomiCloud
from .protocol.errors import AuthenticationError, XiaomiError
from .qr import login

LOG = logging.getLogger("xiaomiqtt")


def arguments(argv=None):
  parser = argparse.ArgumentParser(prog="xiaomiqtt")
  parser.add_argument("-c", "--config", type=Path, default=Path("config.toml"))
  commands = parser.add_subparsers(dest="command", required=True)
  photo = commands.add_parser("photo", help="Capture a fresh local JPEG")
  photo.add_argument("source")
  photo.add_argument("output", type=Path)
  mqtt = commands.add_parser("mqtt", help="Publish camera events and snapshots")
  mqtt.add_argument("--snapshot", metavar="SOURCE", help="Publish one diagnostic snapshot, then exit")
  commands.add_parser("detect", help="Detect people in MQTT camera previews")
  panel = commands.add_parser("web", help="Serve the local MQTT camera dashboard")
  panel.add_argument("--port", type=int, default=8097)
  qr = commands.add_parser("login", help="Authorize through a Xiaomi Home QR code")
  qr.add_argument("--qr-image", type=Path, default=Path("xiaomi-qr.png"))
  return parser.parse_args(argv)


async def poll(pool: CameraPool, source: str, worker: SnapshotWorker, broker, config: Config, started: int):
  from .mqtt import PublishError

  poller = None
  while True:
    try:
      await broker.wait_ready(timeout=config.poll_interval)
      device = pool.devices.get(source)
      if device is None:
        LOG.warning("%s camera missing from inventory or has unsupported model", source)
        await asyncio.sleep(max(30, config.poll_interval))
        await pool.discover()
        continue
      if poller is None or poller.did != device.did:
        poller = EventPoller(
          source, device.did, started, config.event_overlap * 1000, config.max_event_age * 1000,
        )
      for event in await poller.poll(partial(fetch_cloud_events, pool.cloud, device), now_ms()):
        try:
          await worker.submit(event)
        except PublishError:
          # QoS 1 failure may mean the broker received an event but its ACK was lost.
          # The overlap retry uses the same event_id.
          poller.seen.pop(event.event_id, None)
          LOG.warning("%s MQTT event publication unconfirmed", source)
    except AuthenticationError:
      LOG.warning("%s Xiaomi camera authorization failed; trying configured credentials", source)
      try:
        await pool.refresh_authorization()
      except XiaomiError as exc:
        LOG.warning("%s run xiaomiqtt login if authorization has expired (%s)", source, type(exc).__name__)
        await asyncio.sleep(max(30, config.poll_interval))
    except PublishError as exc:
      LOG.warning("%s %s", source, exc)
    except XiaomiError as exc:
      LOG.warning("%s event poll failed: %s", source, exc)
    await asyncio.sleep(config.poll_interval)


async def consume(worker: SnapshotWorker) -> None:
  from .mqtt import PublishError

  while True:
    try:
      await worker.run_next()
    except PublishError:
      LOG.warning("%s MQTT snapshot publication unconfirmed", worker.topics.source)


async def run_mqtt(config: Config, pool: CameraPool, single: str | None, started: int) -> bool:
  from .mqtt import Broker, PublishError

  sources = [single] if single else config.cameras
  pairs = []
  tasks = []
  try:
    for source in sources:
      topics = Topics(source, config.prefix)
      broker = Broker(config, topics, status=single is None)
      worker = SnapshotWorker(topics, broker.publish, pool.snapshot, config.queue_size, config.queue_max_age)
      pairs.append((broker, worker))
      await broker.start()
      if single:
        await broker.wait_ready()
        await worker.submit(manual_event(source))
        return await worker.run_next()
      if config.preview:
        from .preview import Preview, broadcast
        pool.previews[source] = Preview(pool, source)
        tasks.append(asyncio.create_task(
          broadcast(pool.previews[source], broker, continuous=config.home_assistant),
        ))
      if config.settings:
        from .settings import CameraSettings
        tasks.append(asyncio.create_task(CameraSettings(pool, broker).run()))
      tasks.extend([
        asyncio.create_task(poll(pool, source, worker, broker, config, started)),
        asyncio.create_task(consume(worker)),
      ])
    await asyncio.gather(*tasks)
    return True
  except PublishError as exc:
    LOG.error("%s", exc)
    return False
  finally:
    for task in tasks:
      task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await asyncio.gather(*(preview.close() for preview in pool.previews.values()))
    # Each source can drain concurrently even when another loses the broker.
    async def finish(broker, worker):
      try:
        await worker.drain()
      except PublishError:
        LOG.warning("%s could not report pending snapshots during shutdown", worker.topics.source)
      finally:
        await broker.stop()
    await asyncio.gather(*(finish(*pair) for pair in pairs))


async def run(args, config: Config | DetectionConfig) -> bool:
  loop = asyncio.get_running_loop()
  task = asyncio.current_task()
  loop.add_signal_handler(signal.SIGTERM, task.cancel)
  try:
    if args.command == "detect":
      from .detection_mqtt import run_detection
      await run_detection(config)
      return True
    source = getattr(args, "source", None) or getattr(args, "snapshot", None)
    if source is not None and source not in config.cameras:
      raise ValueError("Unknown camera source")
    started = now_ms()
    if args.command == "web":
      from .web import serve
      await serve(config, args.port)
      return True
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
      if args.command == "login":
        await login(session, config.credentials, args.qr_image)
        LOG.info("Xiaomi credentials saved")
        return True
      cloud = XiaomiCloud(session, "cn")
      pool = CameraPool(cloud, config.cameras, config.capture_timeout, config.credentials)
      await authenticate(cloud, config.credentials)
      await pool.discover()
      if args.command == "photo":
        jpeg = await pool.snapshot(source)
        atomic_write(args.output, jpeg)
        LOG.info("%s JPEG saved (%d bytes)", source, len(jpeg))
        return True
      return await run_mqtt(config, pool, source, started)
  except asyncio.CancelledError:
    return True
  finally:
    loop.remove_signal_handler(signal.SIGTERM)


def main(argv=None) -> int:
  os.umask(0o077)
  logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
  args = arguments(argv)
  try:
    load = load_detection_config if args.command == "detect" else load_config
    return 0 if asyncio.run(run(args, load(args.config))) else 1
  except AuthenticationError:
    LOG.error("Xiaomi authorization failed. Run xiaomiqtt login to renew credentials.")
  except XiaomiError as exc:
    LOG.error("%s", exc)
  except (FileNotFoundError, PermissionError) as exc:
    LOG.error("%s opening a file or executable", type(exc).__name__)
  except (ValueError, TimeoutError) as exc:
    LOG.error("%s", "Camera capture timed out" if isinstance(exc, TimeoutError) else exc)
  except (OSError, aiohttp.ClientError) as exc:
    LOG.error("Operation failed (%s)", type(exc).__name__)
  return 1
