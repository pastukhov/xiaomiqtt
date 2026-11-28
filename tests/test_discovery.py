import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock

from xiaomiqtt.camera import CameraPool, MODEL
from xiaomiqtt.config import load_config
from xiaomiqtt.protocol.cloud import CameraDevice


def camera(did, host, model=MODEL):
  return CameraDevice(did, "Xiaomi camera", model, host)


class DiscoveryTests(unittest.IsolatedAsyncioTestCase):
  def test_empty_config_enables_discovery_and_explicit_cameras_keep_old_behavior(self):
    with TemporaryDirectory() as directory:
      path = Path(directory) / "config.toml"
      path.write_text("[mqtt]\n")
      self.assertTrue(load_config(path).auto_discover)
      path.write_text('[cameras]\nfront = "192.0.2.10"\n')
      self.assertFalse(load_config(path).auto_discover)

  async def test_changes_and_conflicting_addresses(self):
    cloud = AsyncMock()
    pool = CameraPool(cloud, {"front": "192.0.2.10"}, auto_discover=True)
    front = camera("10", "192.0.2.10")
    yard = camera("11", "192.0.2.11")
    cloud.devices.return_value = [front, yard, camera("12", "192.0.2.12", "other"),
                                  camera("13", "127.0.0.1"), camera("14", "")]
    await pool.discover()
    self.assertEqual(len(pool.devices), 2)
    src = next(s for s, d in pool.devices.items() if d.did == "11")
    self.assertEqual(pool.devices["front"], front)
    cloud.devices.return_value = [camera("11","192.0.2.25"), camera("15","192.0.2.30"), camera("16","192.0.2.30")]
    await pool.discover()
    self.assertEqual(set(pool.devices), {src})
    self.assertEqual(pool.devices[src].host, "192.0.2.25")
    self.assertIn(src, pool._locks)
    cloud.devices.side_effect = OSError("offline")
    with self.assertRaises(OSError):
      await pool.discover()
    self.assertIn(src, pool.devices)

  async def test_web_learns_only_online_sources_in_its_prefix(self):
    from unittest.mock import MagicMock
    from xiaomiqtt.config import Config
    from xiaomiqtt.web import Dashboard

    cfg = Config(Path("/missing"), {}, "localhost", 1883, False, None, None,
                 auto_discover=True, prefix="house/")
    panel = Dashboard(cfg)
    panel.loop = asyncio.get_running_loop()
    panel.client = MagicMock()
    def announce(topic, status):
      panel._message(panel.client, None, type("Msg", (), dict(topic=topic, retain=True,
                     payload=b'{"status":"' + status + b'"}'))())
    announce("house/xiaomi/new/status", b"offline")
    announce("other/xiaomi/wrong/status", b"online")
    announce("house/xiaomi/new/status", b"online")
    await asyncio.sleep(0)
    self.assertEqual(set(panel.sources), {"new"})
    self.assertEqual(panel.sources["new"].status, "online")
    self.assertIn("house/xiaomi/new/preview/frame", panel.routes)

  async def test_detector_can_consume_discovered_sources(self):
    from xiaomiqtt.config import load_detection_config
    from xiaomiqtt.detection import Detector, Frame
    from test_detection import BRIGHT, FakeBroker, FakePyramid

    with TemporaryDirectory() as directory:
      path = Path(directory)/"config.toml"
      path.write_text('[detection]\npyramid_url = "http://pyramid/detect"\n')
      cfg = load_detection_config(path)
    broker = FakeBroker()
    detector = Detector(cfg, FakePyramid(), broker, clock=lambda: 10)
    await detector.ingest("new", Frame(BRIGHT, 10, 123, broker.connection))
    self.assertIn("new", detector.motion)

  async def test_stable_alias_survives_restart_with_new_ip(self):
    cloud = AsyncMock()
    cloud.devices.return_value = [camera("example", "192.0.2.10")]
    pool = CameraPool(cloud, {}, auto_discover=True)
    await pool.discover()
    stable, = pool.devices
    with TemporaryDirectory() as directory:
      path = Path(directory) / "config.toml"
      path.write_text(f'[xiaomi]\nauto_discover=true\n[cameras]\nfront="{stable}"\n')
      cfg = load_config(path)
    cloud.devices.return_value = [camera("example", "192.0.2.20")]
    rebooted = CameraPool(cloud, cfg.cameras, auto_discover=True)
    await rebooted.discover()
    self.assertEqual(list(rebooted.devices), ["front"])
    self.assertEqual(rebooted.devices["front"].host, "192.0.2.20")

  def test_photo_accepts_output_only(self):
    from xiaomiqtt.cli import arguments
    args = arguments(["photo", "first.jpg"])
    self.assertIsNone(args.source)
    self.assertEqual(args.output, Path("first.jpg"))
    self.assertEqual(arguments(["photo","front","first.jpg"]).source, "front")

  async def test_periodic_reconciliation_preserves_other_camera(self):
    from dataclasses import replace
    from unittest.mock import patch
    from xiaomiqtt.cli import run_mqtt
    from xiaomiqtt.config import Config

    cfg = Config(Path("/missing"), {}, "localhost", 1883, False, None, None, auto_discover=True)
    cfg = replace(cfg, discovery_interval=0.01)
    pool = CameraPool(AsyncMock(), {}, auto_discover=True)
    one, two = camera("one","192.0.2.40"), camera("two","192.0.2.41")
    moved = camera("two","192.0.2.42")
    pool.cloud.devices.side_effect = [[one], OSError("down"), [one,two], [one,moved], [moved]]
    stopped = asyncio.Event()
    started, closed = [], []
    async def serve(config, pool, source, timestamp):
      address = pool.devices[source].host
      started.append(address)
      try:
        await asyncio.Event().wait()
      finally:
        closed.append(address)
        if address == one.host:
          stopped.set()
    with patch("xiaomiqtt.cli.run_source", serve):
      task = asyncio.create_task(run_mqtt(cfg, pool, None, 0))
      try:
        await asyncio.wait_for(stopped.wait(), 1)
      finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    self.assertEqual(started, [one.host, two.host, moved.host])
    self.assertEqual(closed, [two.host, one.host, moved.host])
