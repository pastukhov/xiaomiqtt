import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock
from time import monotonic, time

from xiaomiqtt.gateway import Topics
from xiaomiqtt.settings import CameraSettings


class SettingsTests(unittest.IsolatedAsyncioTestCase):
  def setUp(self):
    self.device = SimpleNamespace(did="123")
    self.cloud = AsyncMock()
    self.broker = SimpleNamespace(topics=Topics("cam-3", "yard/"), publish=AsyncMock())
    self.handler = CameraSettings(
      SimpleNamespace(devices={"cam-3": self.device}, cloud=self.cloud), self.broker,
    )

  async def test_motor_step_is_not_repeated_after_lost_ack(self):
    client = SimpleNamespace(video_ready=True, pan_tilt=AsyncMock(side_effect=TimeoutError))
    self.handler.pool.previews = {"cam-3": SimpleNamespace(active=True, client=client)}
    command = {"request_id": "step", "pan": "left", "expires_at": int(time()) + 15}
    for _ in range(2):
      await self.handler.command(monotonic(), json.dumps(command))
      self.assertEqual(self.broker.publish.await_args.args[1]["status"], "unconfirmed")
    await self.handler.command(monotonic(), json.dumps(dict(command, request_id="old", expires_at=0)))
    self.assertEqual(self.broker.publish.await_args.args[1]["status"], "expired")
    client.pan_tilt.assert_awaited_once_with("left")
    self.cloud.request.assert_not_awaited()

  async def test_set_then_observe(self):
    row = {"did": "123", "siid": 2, "piid": 4, "code": 0}
    self.cloud.request.side_effect = [[row], [dict(row, value=True)]]
    await self.handler.command(monotonic(), b'{"time_watermark":true,"request_id":"a"}')
    self.cloud.request.assert_any_await("/miotspec/prop/set", {"params": [
      {"did": "123", "siid": 2, "piid": 4, "value": True},
    ]}, retry=False)
    self.broker.publish.assert_any_await("yard/xiaomi/cam-3/settings", {"time_watermark": True}, retain=False)
    self.assertEqual(self.broker.publish.await_args.args[1], {
      "status": "confirmed", "property": "time_watermark", "request_id": "a",
    })

  async def test_rejects_invalid_or_expired_assignments(self):
    for payload in (b'{"on":1}', b'{"on":true,"on":false}', b'{"motion_tracking":true}',
                    b'{"recording_mode":0}', b'{"image_rollover":true}', b'{"did":"other"}',
                    b'{"on":true,"time_watermark":false}', b'null', b'['):
      await self.handler.command(monotonic(), payload)
      self.assertEqual(self.broker.publish.await_args.args[1]["status"], "invalid_command")
    await self.handler.command(monotonic()-31, b'{"night_shot":1}')
    self.assertEqual(self.broker.publish.await_args.args[1]["status"], "expired")
    self.cloud.request.assert_not_awaited()

  async def test_ignores_another_devices_reply(self):
    self.cloud.request.return_value = [{"did":"999", "siid":2, "piid":1, "code":0}]
    await self.handler.command(monotonic(), json.dumps({"on": True}).encode())
    self.assertEqual(self.broker.publish.await_args.args[1]["status"], "device_rejected")

  async def test_merges_full_empty_partial_and_full_observations(self):
    from xiaomiqtt.settings import PROPERTIES

    original = {key: True if options is None else options[0]
                for key, (_, options) in PROPERTIES.items()}
    updated = dict(original, on=False)
    def rows(values):
      return [{"did": "123", "siid": 2, "piid": PROPERTIES[key][0], "code": 0,
               "value": value} for key, value in values.items()]
    self.cloud.request.side_effect = [rows(original), [], rows({"on": False}), rows(updated)]
    for expected in (original, {}, {"on": False}, updated):
      self.assertEqual(await self.handler.refresh(), expected)

    values = [call.args[1] for call in self.broker.publish.await_args_list
              if call.args[0] == self.handler.topic]
    metadata = [call.args[1] for call in self.broker.publish.await_args_list
                if call.args[0] == self.handler.topic + "/freshness"]
    self.assertEqual(values, [original, updated, updated])
    self.assertEqual([sample["status"] for sample in metadata], ["fresh", "unavailable", "partial", "fresh"])
    self.assertEqual(metadata[2]["fresh"], ["on"])

  async def test_bootstrap_keeps_existing_retained_until_received(self):
    row = {"did": "123", "siid": 2, "piid": 1, "code": 0, "value": False}
    self.cloud.request.return_value = [row]
    await self.handler.refresh()
    self.broker.publish.assert_any_await(self.handler.topic, {"on": False}, retain=False)
    self.broker.settings_seed = {"time_watermark": True, "on": True}
    await self.handler.refresh()
    self.broker.publish.assert_any_await(self.handler.topic, {"time_watermark": True, "on": False}, retain=True)

  async def test_empty_read_does_not_confirm_written_cached_value(self):
    from unittest.mock import patch
    self.broker.settings_seed = {"on": True}
    row = {"did": "123", "siid": 2, "piid": 1, "code": 0}
    self.cloud.request.side_effect = [[row], [], [], []]
    with patch("xiaomiqtt.settings.asyncio.sleep", new_callable=AsyncMock):
      await self.handler.command(monotonic(), b'{"on":true,"request_id":"fresh"}')
    self.assertEqual(self.broker.publish.await_args.args[1]["status"], "unconfirmed")
    self.assertFalse(any(call.args[0] == self.handler.topic
                         for call in self.broker.publish.await_args_list))

  async def test_transport_failure_retains_known_values(self):
    from xiaomiqtt.protocol.errors import CloudError
    self.broker.settings_seed = {"on": True}
    self.cloud.request.side_effect = CloudError("Transport interrupted")
    with self.assertRaises(CloudError):
      await self.handler.refresh()
    calls = self.broker.publish.await_args_list
    self.assertEqual([call.args[0] for call in calls], [self.handler.topic + "/freshness"])
    self.assertEqual(calls[0].args[1]["status"], "unavailable")
    self.assertEqual(calls[0].args[1]["fresh"], [])
