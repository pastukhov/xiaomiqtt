import asyncio
from importlib.util import find_spec
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, Mock

from xiaomiqtt.config import Config, load_config
from xiaomiqtt.gateway import Topics
from xiaomiqtt.home_assistant import discovery
from xiaomiqtt.mqtt import Broker
from xiaomiqtt.preview import broadcast
from xiaomiqtt.settings import PROPERTIES
from xiaomiqtt.web import Dashboard


class HomeAssistantTests(unittest.IsolatedAsyncioTestCase):
  def config(self, **flags):
    return Config(Path("/missing"), {"cam-3": "192.0.2.10"}, "localhost", 1883,
                  False, None, None, **flags)

  def test_stable_device_discovery_and_miot_types(self):
    topic, payload = discovery(Topics("cam-3", "yard/"), settings=True)
    self.assertRegex(topic, r"^homeassistant/device/xiaomiqtt_cam-3_[0-9a-f]{10}/config$")
    self.assertEqual(topic, discovery(Topics("cam-3", "yard/"), settings=False)[0])
    self.assertNotEqual(topic, discovery(Topics("cam-3"), settings=True)[0])
    self.assertEqual(payload["availability"][0]["topic"], "yard/xiaomi/cam-3/status")
    self.assertEqual(payload["device"]["name"], "Xiaomi chuangmi.camera.ipc020 · cam-3")
    components = payload["components"]
    self.assertIsNone(components["camera"]["name"])
    self.assertEqual(components["on"]["name"], "Спящий режим")
    self.assertEqual(set(components) - {"camera", "pan_left", "pan_right"}, set(PROPERTIES))
    self.assertEqual(components["camera"]["topic"], "yard/xiaomi/cam-3/preview/frame")
    self.assertEqual(components["camera"]["encoding"], "")
    self.assertNotIn("command_topic", components["motion_tracking"])
    self.assertEqual(components["motion_tracking"]["platform"], "binary_sensor")
    for key, (_, values) in PROPERTIES.items():
      if key == "motion_tracking":
        continue
      setting = components[key]
      self.assertEqual(setting["command_topic"], "yard/xiaomi/cam-3/settings/set")
      self.assertEqual(setting["state_topic"], "yard/xiaomi/cam-3/settings")
      if values is None:
        self.assertEqual(setting["platform"], "switch")
        self.assertEqual(json.loads(setting["payload_on"]), {key: key != "on"})
        self.assertEqual(json.loads(setting["payload_off"]), {key: key == "on"})
      else:
        self.assertEqual(setting["platform"], "select")
        self.assertEqual(len(setting["options"]), len(values))

  def test_home_assistant_mode_requires_preview(self):
    with TemporaryDirectory() as temp:
      path = Path(temp) / "config.toml"
      path.write_text('[mqtt]\nhome_assistant=true\n[cameras]\ncam="192.0.2.10"\n')
      with self.assertRaisesRegex(ValueError, "preview"):
        load_config(path)

  async def test_web_does_not_publish_preview_requests_in_ha_mode(self):
    dashboard = Dashboard(self.config(home_assistant=True, preview=True))
    dashboard.client = Mock()
    dashboard.request_preview("cam-3")
    dashboard.client.publish.assert_not_called()

  async def test_gateway_connect_publishes_discovery_and_wakes_continuous_preview(self):
    broker = Broker(self.config(home_assistant=True, preview=True), Topics("cam-3"))
    broker.loop = asyncio.get_running_loop()
    client = Mock()
    client.publish.return_value.rc = 0
    broker._on_connect(client, None, None, Mock(is_failure=False), None)
    await asyncio.wait_for(broker.preview_requested.wait(), 0.1)
    self.assertFalse(client.subscribe.called)
    first = client.publish.call_args_list[0]
    self.assertTrue(first.args[0].startswith("homeassistant/device/"))
    self.assertEqual(first.kwargs, {"qos": 1, "retain": True})

  async def test_continuous_frames_disconnect_and_reconnect(self):
    broker = Broker(self.config(home_assistant=True, preview=True), Topics("cam-3"))
    broker.client = Mock()
    broker.client.publish.return_value.rc = 0
    broker.client.publish.return_value.is_published.return_value = True
    preview = Mock()
    published = asyncio.Event()
    async def frame(after):
      await asyncio.sleep(0.01)
      published.set()
      return after + 1, b"frame"
    preview.next = AsyncMock(side_effect=frame)
    preview.close = AsyncMock()
    task = asyncio.create_task(broadcast(preview, broker, continuous=True))
    try:
      broker.preview_requested.set()
      await asyncio.wait_for(published.wait(), 0.5)
      await asyncio.sleep(0.02)
      broker.client.publish.assert_called()
      broker.client.publish.reset_mock()
      broker.client.is_connected.return_value = False
      broker._expire_preview()
      await asyncio.sleep(0.03)
      preview.close.assert_awaited()
      broker.client.publish.assert_not_called()
      broker.client.is_connected.return_value = True
      broker.preview_requested.set()
      async with asyncio.timeout(1):
        while not broker.client.publish.called:
          await asyncio.sleep(0.01)
    finally:
      task.cancel()
      await asyncio.gather(task, return_exceptions=True)

  @unittest.skipUnless(find_spec("jinja2"), "Jinja2 unavailable")
  def test_select_and_switch_templates_render_miot_json(self):
    from jinja2 import Environment, StrictUndefined

    env = Environment(undefined=StrictUndefined)
    _, payload = discovery(Topics("cam-3"), settings=True)
    components = payload["components"]
    from datetime import datetime, timezone
    ts = datetime.now(timezone.utc)
    for direction in ("left", "right"):
      button = components["pan_" + direction]
      self.assertEqual((button["platform"], button["qos"], button["retain"]), ("button", 0, False))
      self.assertEqual(button["command_topic"], "xiaomi/cam-3/settings/set")
      rendered = env.from_string(button["command_template"]).render(utcnow=lambda: ts, value=button["payload_press"])
      command = json.loads(rendered)
      self.assertEqual(command["pan"], direction)
      self.assertEqual(command["expires_at"], int(ts.timestamp()) + 15)
      self.assertRegex(command["request_id"], r"^ha-[0-9]{20}$")
    for key, (_, values) in PROPERTIES.items():
      component = components[key]
      state = env.from_string(component["value_template"])
      self.assertEqual(state.render(value_json={}), "None")
      if values is None:
        self.assertEqual(state.render(value_json={key: True}), "OFF" if key == "on" else "ON")
        self.assertEqual(state.render(value_json={key: False}), "ON" if key == "on" else "OFF")
        self.assertEqual(state.render(value_json={key: 1}), "None")
      else:
        command = env.from_string(component["command_template"])
        for label, value in zip(component["options"], values, strict=True):
          self.assertEqual(state.render(value_json={key: value}), label)
          self.assertEqual(json.loads(command.render(value=label)), {key: value})
        self.assertEqual(json.loads(command.render(value="unexpected")), {})
    available = env.from_string(payload["availability"][0]["value_template"])
    for value in ("online", "offline"):
      self.assertEqual(available.render(value_json={"status": value}), value)

  def test_optional_bridge_status_requires_both_availability_signals(self):
    topics = Topics("cam-3", "yard/")
    _, direct = discovery(topics, settings=False)
    _, bridged = discovery(topics, settings=False, bridge_status_topic="xiaomiqtt/ha-bridge/status")
    self.assertNotIn("availability_mode", direct)
    self.assertEqual(bridged["availability_mode"], "all")
    self.assertEqual(bridged["availability"], [direct["availability"][0], {
      "topic": "xiaomiqtt/ha-bridge/status",
      "payload_available": "1", "payload_not_available": "0",
    }])

  def test_bridge_status_must_be_an_exact_topic(self):
    with TemporaryDirectory() as temp:
      path = Path(temp) / "config.toml"
      template = '[mqtt]\nhome_assistant_bridge_status_topic = "{}"\n[cameras]\ncam="192.0.2.10"\n'
      path.write_text(template.format("xiaomiqtt/ha-bridge/status"))
      self.assertEqual(load_config(path).home_assistant_bridge_status_topic, "xiaomiqtt/ha-bridge/status")
      path.write_text(template.format(""))
      self.assertEqual(load_config(path).home_assistant_bridge_status_topic, "")
      path.write_text(template.format("xiaomiqtt/#"))
      with self.assertRaisesRegex(ValueError, "home_assistant_bridge_status_topic"):
        load_config(path)
