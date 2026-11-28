import asyncio
import base64
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from xiaomiqtt.camera import CameraPool, atomic_write, decode_jpeg, match_camera, MODEL
from xiaomiqtt.events import EventPoller, manual_event
from xiaomiqtt.gateway import Topics, SnapshotWorker
from xiaomiqtt.protocol.cloud import CameraDevice
from xiaomiqtt.protocol.miss import VideoPacket


class CameraTests(unittest.IsolatedAsyncioTestCase):
  def test_model_and_host_required(self):
    devices = [CameraDevice("1", "one", "other", "10.1.1.1")]
    self.assertIsNone(match_camera(devices, "10.1.1.1"))
    self.assertEqual(match_camera(devices + [CameraDevice("2", "two", MODEL, "10.1.1.1")], "10.1.1.1").did, "2")

  async def test_capture_failure_closes_session(self):
    cloud = AsyncMock()
    client = AsyncMock()
    client.read_video.side_effect = TimeoutError
    pool = CameraPool(cloud, {"cam": "10.1.1.1"})
    pool.devices["cam"] = CameraDevice("2", "two", MODEL, "10.1.1.1")
    with patch("xiaomiqtt.camera.TutkClient.connect", return_value=client), self.assertRaises(TimeoutError):
      await pool.snapshot("cam")
    client.close.assert_awaited_once()

  async def test_record_waits_for_keyframe_after_fifty_packets(self):
    cloud = AsyncMock()
    client = AsyncMock()
    prefix = b"\x00\x00\x00\x01"
    inter = prefix + b"\x02\x01inter"
    header = b"".join(prefix + bytes([kind << 1, 1]) + b"config" for kind in (32, 33, 34))
    key = prefix + b"\x26\x01key"
    client.read_video.side_effect = [
      VideoPacket(5, i, 0, i, payload)
      for i, payload in enumerate([inter] * 60 + [header, key] + [inter] * 8)
    ]
    pool = CameraPool(cloud, {"cam": "10.1.1.1"})
    device = CameraDevice("2", "two", MODEL, "10.1.1.1")
    with tempfile.TemporaryDirectory() as tmp, patch("xiaomiqtt.camera.TutkClient.connect", return_value=client):
      raw = Path(tmp) / "video"
      await pool._record("cam", device, raw)
      self.assertEqual(raw.read_bytes(), header + key)
    self.assertEqual(client.read_video.await_count, 62)

  async def test_capture_deadline_closes_session(self):
    cloud = AsyncMock()
    client = AsyncMock()

    async def blocked_read():
      await asyncio.sleep(10)

    client.read_video.side_effect = blocked_read
    pool = CameraPool(cloud, {"cam": "10.1.1.1"}, timeout=0.01)
    pool.devices["cam"] = CameraDevice("2", "two", MODEL, "10.1.1.1")
    with patch("xiaomiqtt.camera.TutkClient.connect", return_value=client), self.assertRaises(TimeoutError):
      await pool.snapshot("cam")
    client.close.assert_awaited_once()

  @unittest.skipUnless(shutil.which("ffmpeg"), "FFmpeg unavailable")
  async def test_ffmpeg_decodes_one_h264_frame_and_writes_jpeg(self):
    with tempfile.TemporaryDirectory() as tmp:
      raw, decoded, output = (Path(tmp) / name for name in ("video", "decoded.jpg", "result.jpg"))
      subprocess.run([
        "ffmpeg", "-nostdin", "-loglevel", "error", "-f", "lavfi",
        "-i", "color=s=32x32:r=1", "-frames:v", "1", "-threads", "1",
        "-c:v", "libx264", "-f", "h264", str(raw),
      ], check=True, timeout=10)
      jpeg = await decode_jpeg(raw, decoded, "h264")
      atomic_write(output, b"old")
      atomic_write(output, jpeg)
      subprocess.run([
        "ffmpeg", "-nostdin", "-loglevel", "error", "-xerror", "-i", str(output), "-f", "null", "-",
      ], check=True, timeout=10)
      self.assertEqual(output.read_bytes(), jpeg)
      self.assertEqual(sorted(Path(tmp).iterdir()), sorted((raw, decoded, output)))

  async def test_reject_unknown_source(self):
    with self.assertRaisesRegex(ValueError, "Unknown camera source"):
      await CameraPool(AsyncMock(), {}).snapshot("missing")


class JournalConfigTests(unittest.IsolatedAsyncioTestCase):
  async def test_gateway_stays_connected_without_polling_disabled_journal(self):
    from xiaomiqtt.cli import run_source
    from xiaomiqtt.config import load_config

    with tempfile.TemporaryDirectory() as tmp:
      config_file = Path(tmp) / "config.toml"
      config_file.write_text("[xiaomi]\njournal_events = false\n")
      config = load_config(config_file)
    started = asyncio.Event()
    broker = AsyncMock()
    broker.start.side_effect = started.set
    with patch("xiaomiqtt.mqtt.Broker", return_value=broker), patch("xiaomiqtt.cli.poll") as poll:
      task = asyncio.create_task(run_source(config, AsyncMock(), "test", 0))
      try:
        await asyncio.wait_for(started.wait(), 1)
        await asyncio.sleep(0)
        poll.assert_not_called()
        self.assertFalse(task.done())
      finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    broker.stop.assert_awaited_once()


class PollTests(unittest.IsolatedAsyncioTestCase):
  async def test_overlap_retries_and_deduplicates(self):
    entries = [{"createTime": 100001, "fileId": "sensitive", "tags": ["Motion"]}]
    fetch = AsyncMock(side_effect=[TimeoutError, entries, entries])
    poller = EventPoller("cam", "2", 100_000, 10_000, 60_000)
    with self.assertRaises(TimeoutError):
      await poller.poll(fetch, 101_000)
    events = await poller.poll(fetch, 102_000)
    self.assertEqual(len(events), 1)
    self.assertEqual(events[0].original_type, ["Motion"])
    self.assertNotIn("sensitive", events[0].event_id)
    self.assertEqual(await poller.poll(fetch, 103_000), [])
    self.assertEqual(fetch.await_args_list[1].args[0], 100_000)

  async def test_excludes_prestart_and_stale(self):
    records = [
      {"createTime": 99_999, "fileId": "old"},
      {"createTime": 100_001, "fileId": "also old"},
    ]
    poller = EventPoller("cam", "2", 100_000, 10_000, 60_000)
    self.assertEqual(await poller.poll(AsyncMock(return_value=records), 161_000), [])


class SnapshotWorkerTests(unittest.IsolatedAsyncioTestCase):
  async def test_publication_correlates_image(self):
    publish = AsyncMock()
    snap = AsyncMock(return_value=b"jpeg")
    worker = SnapshotWorker(Topics("cam"), publish, snap, 1, 10)
    event = manual_event("cam")
    await worker.submit(event)
    await worker.run_next()
    self.assertEqual(publish.await_args_list[0].args[0], "xiaomi/cam/event")
    topic, payload = publish.await_args_list[1].args
    self.assertEqual(topic, "yaic/input/cam/image")
    self.assertEqual(payload["event_id"], event.event_id)
    self.assertEqual(payload["device"], "cam")
    self.assertEqual(base64.b64decode(payload["image_b64"]), b"jpeg")

  async def test_report_queue_overflow_and_capture_failure(self):
    publish = AsyncMock()
    snap = AsyncMock(side_effect=TimeoutError)
    worker = SnapshotWorker(Topics("cam"), publish, snap, 1, 10)
    first, second = manual_event("cam"), manual_event("cam")
    await worker.submit(first)
    await worker.submit(second)
    await worker.run_next()
    errors = {args[1]["event_id"]: args[1]["reason"] for args, kwargs in publish.await_args_list
              if args[1].get("event_type") == "snapshot_unavailable"}
    self.assertEqual(errors, {first.event_id: "capture_failed", second.event_id: "queue_full"})

  async def test_expired_queue_item_does_not_capture(self):
    publish = AsyncMock()
    snap = AsyncMock()
    worker = SnapshotWorker(Topics("cam"), publish, snap, 1, 5)
    with patch("xiaomiqtt.gateway.monotonic", side_effect=[0, 6]):
      await worker.submit(manual_event("cam"))
      await worker.run_next()
    snap.assert_not_awaited()
    self.assertEqual(publish.await_args.args[1]["reason"], "snapshot_job_expired")
