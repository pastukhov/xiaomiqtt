import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from xiaomiqtt.cli import arguments
from xiaomiqtt.config import load_config, load_detection_config


class EndpointTests(unittest.TestCase):
  def test_addresses_apply_to_every_service(self):
    env = {"XIAOMIQTT_MQTT_HOST": "shared.example", "XIAOMIQTT_MQTT_PORT": "8884",
           "XIAOMIQTT_MQTT_TLS": "true", "XIAOMIQTT_CAMERAS": '{"front":"192.0.2.12"}',
           "XIAOMIQTT_PYRAMID_URL": "http://pyramid.example:8175/detect",
           "XIAOMIQTT_WEB_HOST": "127.0.0.2", "XIAOMIQTT_WEB_PORT": "8123"}
    with TemporaryDirectory() as d, patch.dict(os.environ, env):
      path = Path(d, "config.toml")
      path.write_text('[mqtt]\nhost="old"\nport=1883\n[cameras]\nold="192.0.2.10"\n')
      gateway, detector = load_config(path), load_detection_config(path)
      for service in (gateway, detector):
        self.assertEqual((service.mqtt_host, service.mqtt_port, service.mqtt_tls), ("shared.example", 8884, True))
      self.assertEqual(detector.pyramid_url, env["XIAOMIQTT_PYRAMID_URL"])
      self.assertEqual(gateway.cameras, {"front":"192.0.2.12"})
      self.assertEqual(detector.sources, ("front",))
      self.assertEqual(arguments(["web"]).host, "127.0.0.2")
      self.assertEqual(arguments(["web"]).port, 8123)
      self.assertEqual(arguments(["web","--port","8097"]).port, 8097)

  def test_invalid_values_are_rejected(self):
    with TemporaryDirectory() as d:
      path = Path(d, "config.toml")
      path.write_text("")
      for name, value in [("MQTT_PORT","0"), ("MQTT_PORT","1883x"), ("MQTT_TLS","maybe"),
                          ("CAMERAS","[]"), ("CAMERAS","bad json"), ("CAMERAS",'{"bad":"127.0.0.1"}')]:
        with self.subTest(name=name, value=value), patch.dict(os.environ, {"XIAOMIQTT_"+name:value}):
          with self.assertRaises(ValueError):
            load_config(path)
