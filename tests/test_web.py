import asyncio
import unittest
from io import BytesIO

from PIL import Image
from unittest.mock import Mock

from xiaomiqtt.web import Dashboard, CommandError
from xiaomiqtt.preview import Preview, has_concealment_field


class WebTests(unittest.IsolatedAsyncioTestCase):
  def test_gray_concealment_preserves_night_and_color_frames(self):
    for color, expected in [((130, 130, 130), True), ((10, 10, 10), False),
                            ((185, 110, 90), False)]:
      image = Image.new("RGB", (640, 360), color)
      image.paste("white", (30, 12, 100, 19))
      buffer = BytesIO()
      image.save(buffer, "JPEG")
      self.assertEqual(has_concealment_field(buffer.getvalue()), expected)

  async def test_result_requires_correct_source_and_id(self):
    panel = Dashboard(Mock(cameras={"a": "", "b": ""}, prefix="", mqtt_username=None, mqtt_tls=False))
    send = Mock()
    send.return_value.rc = 0
    panel.client = Mock(publish=send)
    task = asyncio.create_task(panel.set_property("a", "on", True, 0.1))
    await asyncio.sleep(0)
    (source, ident), = panel.pending
    panel.receive("b", "result", f'{{"request_id":"{ident}","status":"confirmed"}}'.encode())
    self.assertFalse(task.done())
    panel.receive(source, "result", f'{{"request_id":"{ident}","status":"device_rejected"}}'.encode())
    self.assertEqual((await task)["status"], "device_rejected")

  async def test_timeout_clears_request(self):
    panel = Dashboard(Mock(cameras={"a": ""}, prefix="", mqtt_username=None, mqtt_tls=False))
    panel.client = Mock()
    panel.client.publish.return_value.rc = 0
    with self.assertRaisesRegex(CommandError, "timeout"):
      await panel.set_property("a", "on", True, 0.01)
    self.assertFalse(panel.pending)

  async def test_old_frame_is_marked_stale(self):
    panel = Dashboard(Mock(cameras={"a": ""}, prefix="", mqtt_username=None, mqtt_tls=False))
    panel.receive("a", "frame", b"\xff\xd8test\xff\xd9", timestamp=1)
    state = panel.state("a", now=9)
    self.assertEqual(state["video"], "stale")
    self.assertEqual(state["display_name"], "Xiaomi chuangmi.camera.ipc020 · a")

  async def test_preview_failure_unblocks_waiter(self):
    preview = Preview(Mock(), "a")
    async def fail():
      raise RuntimeError("camera unavailable")
    preview.run = fail
    with self.assertRaises(ConnectionError):
      await asyncio.wait_for(preview.next(-1), timeout=0.1)
    await preview.close()

  async def test_decoder_eof_waits_for_another_keyframe_in_same_session(self):
    from unittest.mock import AsyncMock, patch

    pool = Mock(devices={"cam": Mock()}, _locks={"cam": asyncio.Lock()}, cloud=AsyncMock())
    preview = Preview(pool, "cam")
    client = AsyncMock()
    resumed = asyncio.Event()

    async def decode(active_client):
      self.assertIs(active_client, client)
      if preview.frame:
        raise ExceptionGroup("decoder", [asyncio.IncompleteReadError(b"", 10)])
      resumed.set()
      await asyncio.Future()

    preview.frame = b"old JPEG"
    with patch("xiaomiqtt.preview.TutkClient.connect", return_value=client) as connect:
      with patch.object(preview, "decode_stream", side_effect=decode):
        task = asyncio.create_task(preview.run())
        try:
          await asyncio.wait_for(resumed.wait(), 1)
          connect.assert_awaited_once()
          self.assertIsNone(preview.frame)
        finally:
          task.cancel()
          await asyncio.gather(task, return_exceptions=True)
    client.close.assert_awaited_once()

  async def test_lease_expires_during_startup_and_releases_preview(self):
    from time import monotonic
    from unittest.mock import AsyncMock
    from xiaomiqtt.preview import broadcast

    broker = Mock(preview_requested=asyncio.Event(), preview_until=monotonic() + 0.05)
    broker.preview_requested.set()
    closed = asyncio.Event()
    preview = Mock()
    async def wait_for_frame(after):
      await asyncio.Future()
    async def close():
      closed.set()
    preview.next = AsyncMock(side_effect=wait_for_frame)
    preview.close = AsyncMock(side_effect=close)
    task = asyncio.create_task(broadcast(preview, broker))
    try:
      await asyncio.wait_for(closed.wait(), timeout=0.25)
      preview.next.assert_awaited_once()
      broker.client.publish.assert_not_called()
    finally:
      task.cancel()
      await asyncio.gather(task, return_exceptions=True)

  async def test_http_command_requires_loopback_host_and_own_origin(self):
    from aiohttp.test_utils import TestClient, TestServer
    from xiaomiqtt.web import create_app

    panel = Dashboard(Mock(cameras={"a": ""}, prefix="", mqtt_username=None, mqtt_tls=False))
    panel.client = Mock()
    panel.client.is_connected.return_value = False
    async with TestClient(TestServer(create_app(panel, 8097))) as browser:
      valid = {"Host": "localhost:8097", "Origin": "http://localhost:8097"}
      response = await browser.post("/api/settings/a", headers=valid, json={"on": True})
      self.assertEqual(response.status, 503)
      self.assertEqual((await response.json())["status"], "disconnected")
      for headers in (
        {"Host": "other.example:8097", "Origin": "http://other.example:8097"},
        {"Host": "localhost:8097", "Origin": "http://other.example:8097"},
        {"Host": "localhost:8097"},
      ):
        response = await browser.post("/api/settings/a", headers=headers, json={"on": True})
        self.assertEqual(response.status, 403)
      response = await browser.get("/", headers=valid)
      self.assertEqual(response.status, 200)
      self.assertIn("Камеры", await response.text())

  async def test_configured_bind_address_controls_host_validation(self):
    from aiohttp.test_utils import TestClient, TestServer
    from xiaomiqtt.web import create_app

    for host, expected in (("127.0.0.2", "127.0.0.2:9009"), ("0.0.0.0", "127.0.0.1:9009"),
                           ("::1", "[::1]:9009")):
      with self.subTest(bind=host):
        async with TestClient(TestServer(create_app(Mock(), 9009, host))) as client:
          self.assertEqual((await client.get("/", headers={"Host": expected})).status, 200)
          self.assertEqual((await client.get("/", headers={"Host": "external.example:9009"})).status, 403)

  async def test_retained_copy_is_fresh_only_with_matching_recent_observation(self):
    import json
    from time import time
    from xiaomiqtt.settings import settings_fingerprint

    panel = Dashboard(Mock(cameras={"a": ""}, prefix="", mqtt_username=None, mqtt_tls=False))
    panel.receive("a", "status", b'{"status":"online"}')
    panel.receive("a", "settings", b'{"on":true}')
    observation = {"status": "partial", "checked_at": int(time()), "fresh": ["on"],
                   "values_id": settings_fingerprint({"on": False})}
    panel.receive("a", "settings_freshness", json.dumps(observation).encode())
    self.assertEqual(panel.state("a")["settings_fresh"], [])
    panel.receive("a", "settings", b'{"on":false}')
    self.assertEqual(panel.state("a")["settings_fresh"], ["on"])
    observation["checked_at"] -= 120
    panel.receive("a", "settings_freshness", json.dumps(observation).encode())
    self.assertEqual(panel.state("a")["settings_fresh"], [])
    panel.disconnected()
    self.assertEqual(panel.state("a")["settings"], {"on": False})
