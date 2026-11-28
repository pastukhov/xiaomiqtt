from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock

from PIL import Image, ImageDraw

from xiaomiqtt.appearance import NegativeExamples
from xiaomiqtt.config import load_detection_config


class AppearanceTests(IsolatedAsyncioTestCase):
  async def test_template_follows_object_and_nearby_candidate_survives(self):
    with TemporaryDirectory() as tmp:
      directory = Path(tmp)
      template = Image.new("RGB", (16, 32), "white")
      ImageDraw.Draw(template).polygon([(7, 1), (0, 30), (15, 30)], fill="darkgreen")
      template.save(directory / "shrub.png")
      path = directory / "config.toml"
      path.write_text('[detection]\npyramid_url="http://pyramid/detect"\n'
                      '[detection.negative_examples]\nyard="."\n')
      gallery = NegativeExamples(load_detection_config(path).negative_examples["yard"])
      pyramid = AsyncMock()
      pyramid.detect.return_value = []
      for x in (5, 90):
        image = Image.new("RGB", (140, 64), "white")
        image.paste(template, (x, 16))
        box = {"xyxy": [x, 16, x + 16, 48], "confidence": 0.7}
        data = BytesIO()
        image.save(data, "JPEG")
        self.assertFalse(await gallery.contains_person(data.getvalue(), [box], pyramid))
        person = {"xyxy": [x + 17, 16, x + 30, 48], "confidence": 0.7}
        self.assertTrue(await gallery.contains_person(data.getvalue(), [box, person], pyramid))
      self.assertEqual(pyramid.detect.await_count, 2)
      pyramid.detect.return_value = [{"xyxy": [0, 0, 50, 120], "confidence": 0.8}]
      self.assertTrue(await gallery.contains_person(data.getvalue(), [box], pyramid))
