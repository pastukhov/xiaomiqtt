import asyncio
import base64
from dataclasses import replace
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory, NamedTemporaryFile
from types import SimpleNamespace
import unittest

import aiohttp
from aiohttp import web
from PIL import Image

from xiaomiqtt.cli import arguments
from xiaomiqtt.config import load_detection_config
from xiaomiqtt.detection import Detector, Frame, FrameInbox, Pyramid, PyramidError
from xiaomiqtt.detection_mqtt import DetectionBroker
from xiaomiqtt.mqtt import PublishError


def jpeg(shade, *, size=(160, 90), marker=b""):
  buffer = BytesIO()
  Image.new("L", size, color=shade).save(buffer, format="JPEG", comment=marker)
  return buffer.getvalue()


DARK = jpeg(20)
LIGHT = jpeg(160)
BRIGHT = jpeg(230, marker=b"exact candidate")
PERSON = [{"confidence": 0.9, "xyxy": [2, 3, 140, 87]}]
CAM_2_IGNORE_BOX = (0.3203125, 0.2, 0.3453125, 0.2944444)
FALSE_PERSON_1 = {"confidence": 0.79, "xyxy": [205, 72, 221, 106]}
FALSE_PERSON_2 = {"confidence": 0.76, "xyxy": [206, 73, 220, 106]}


class ConfigTests(unittest.TestCase):
  def test_detect_config_needs_no_xiaomi_account_or_camera_addresses(self):
    with NamedTemporaryFile("w") as config:
      config.write('[mqtt]\nhost="broker"\ntopic_prefix="yard/dev"\n'
                   '[detection]\nsources=["cam-1"]\npyramid_url="http://pyramid:8175/detect"\n')
      config.flush()
      args = arguments(["-c", config.name, "detect"])
      loaded = load_detection_config(args.config)
    self.assertEqual(args.command, "detect")
    self.assertEqual(loaded.sources, ("cam-1",))
    self.assertEqual(loaded.mqtt_host, "broker")
    self.assertEqual(loaded.prefix, "yard/dev/")
    self.assertEqual(loaded.pixel_delta, 20)

  def test_detect_can_reuse_camera_names(self):
    with TemporaryDirectory() as directory:
      path = Path(directory, "config.toml")
      path.write_text('[cameras]\ncam-1="192.0.2.11"\n'
                      '[detection]\npyramid_url="http://pyramid:8175/detect"\n')
      self.assertEqual(load_detection_config(path).sources, ("cam-1",))

  def test_invalid_sources_and_url_are_rejected(self):
    with TemporaryDirectory() as directory:
      path = Path(directory, "config.toml")
      for sources, url in [
        ('["cam/1"]', "http://pyramid/detect"),
        ('["cam-1", "cam-1"]', "http://pyramid/detect"),
        ('["cam-1"]', "ftp://pyramid/detect"),
        ('["cam-1"]', "http://user:secret@pyramid/detect"),
      ]:
        with self.subTest(sources=sources, url=url):
          path.write_text(f'[detection]\nsources={sources}\npyramid_url="{url}"\n')
          with self.assertRaises(ValueError):
            load_detection_config(path)

  def test_loads_normalized_boxes_for_configured_sources(self):
    with TemporaryDirectory() as directory:
      path = Path(directory, "config.toml")
      path.write_text('[detection]\nsources=["cam-1", "cam-2"]\npyramid_url="http://pyramid/detect"\n'
                      '[detection.ignore_boxes]\ncam-2=[[0.3203125, 0.2, 0.3453125, 0.2944444], [0, 0, 1, 1]]\n')
      self.assertEqual(load_detection_config(path).ignore_boxes,
                       {"cam-2": (CAM_2_IGNORE_BOX, (0, 0, 1, 1))})

  def test_rejects_invalid_ignore_boxes(self):
    with TemporaryDirectory() as directory:
      path = Path(directory, "config.toml")
      for value in (
        'true',
        '{cam-3=[[0, 0, 1, 1]]}',
        '{cam-2=true}',
        '{cam-2=[0, 0, 1, 1]}',
        '{cam-2=[[true, 0, 1, 1]]}',
        '{cam-2=[[0, 0, 1]]}',
        '{cam-2=[[-0.1, 0, 1, 1]]}',
        '{cam-2=[[0, 0, 1, 1.1]]}',
        '{cam-2=[[0.5, 0, 0.5, 1]]}',
        '{cam-2=[[0, 0.5, 1, 0.4]]}',
        '{cam-2=[[nan, 0, 1, 1]]}',
        '{cam-2=[[0, 0, 1, inf]]}',
        '{cam-2=[' + ','.join(['[0, 0, 1, 1]'] * 17) + ']}',
      ):
        with self.subTest(value=value):
          path.write_text('[detection]\nsources=["cam-1", "cam-2"]\npyramid_url="http://pyramid/detect"\n'
                          f'ignore_boxes={value}\n')
          with self.assertRaisesRegex(ValueError, "ignore_boxes"):
            load_detection_config(path)


class InboxTests(unittest.IsolatedAsyncioTestCase):
  async def test_overflow_keeps_last_frame_for_each_camera(self):
    loop = asyncio.get_running_loop()
    inbox = FrameInbox(loop)
    token = object()

    def incoming():
      for index in range(300):
        inbox.offer("cam-1", Frame(DARK, index, index, token))
      inbox.offer("cam-2", Frame(BRIGHT, 400, 400, token))

    await asyncio.to_thread(incoming)
    frames = await asyncio.wait_for(inbox.take(), 1)
    self.assertEqual(set(frames), {"cam-1", "cam-2"})
    self.assertEqual(frames["cam-1"].received, 299)
    self.assertEqual(frames["cam-2"].jpeg, BRIGHT)

  async def test_transport_ignores_retained_frames_and_unsubscribed_topics(self):
    from xiaomiqtt.config import DetectionConfig

    inbox = FrameInbox(asyncio.get_running_loop())
    broker = DetectionBroker(DetectionConfig(("cam-1",), "http://pyramid/detect"), inbox)
    link = broker.new_connection()
    topic = "xiaomi/cam-1/preview/frame"
    link.subscribed = {topic}
    receive = link.client.on_message
    receive(link.client, None, SimpleNamespace(topic=topic, payload=BRIGHT, retain=True))
    receive(link.client, None, SimpleNamespace(topic=topic.replace("cam-1", "cam-2"), payload=BRIGHT, retain=False))
    with self.assertRaises(TimeoutError):
      await asyncio.wait_for(inbox.take(), 0.02)
    receive(link.client, None, SimpleNamespace(topic=topic, payload=LIGHT, retain=False))
    frames = await asyncio.wait_for(inbox.take(), 1)
    self.assertEqual(frames["cam-1"].jpeg, LIGHT)

  async def test_connection_that_never_acknowledges_subscription_is_replaced(self):
    from xiaomiqtt.config import DetectionConfig

    second_connection = asyncio.Event()
    connections = []

    async def connack_without_suback(reader, writer):
      connections.append(writer)
      if len(connections) == 2:
        second_connection.set()
      try:
        await reader.read(4096)
        writer.write(b"\x20\x03\x00\x00\x00")  # MQTT 5 CONNACK, no SUBACK follows.
        await writer.drain()
        await reader.read()
      finally:
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(connack_without_suback, "127.0.0.1", 0)
    async with server:
      config = DetectionConfig(("cam-1",), "http://pyramid/detect", mqtt_host="127.0.0.1",
                               mqtt_port=server.sockets[0].getsockname()[1])
      broker = DetectionBroker(config, FrameInbox(asyncio.get_running_loop()))
      task = asyncio.create_task(broker.run())
      try:
        await asyncio.wait_for(second_connection.wait(), 8)
        self.assertIsNone(broker.connection)
      finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


class FakePyramid:
  def __init__(self, result=PERSON):
    self.calls = []
    self.result = result
    self.started = asyncio.Event()
    self.release = asyncio.Event()
    self.release.set()

  async def detect(self, payload, size):
    self.calls.append((payload, size))
    self.started.set()
    await self.release.wait()
    if isinstance(self.result, Exception):
      raise self.result
    return self.result


class FakeBroker:
  def __init__(self):
    self.connection = object()
    self.calls = []
    self.reject_image = False

  async def publish(self, topic, payload, deadline):
    self.calls.append((topic, payload.copy(), deadline))
    if self.reject_image and topic.endswith("/image"):
      self.reject_image = False
      raise PublishError("disconnect")


class DetectorTests(unittest.IsolatedAsyncioTestCase):
  def setUp(self):
    from xiaomiqtt.config import DetectionConfig

    self.clock = 10.0
    self.pyramid = FakePyramid()
    self.broker = FakeBroker()
    self.config = DetectionConfig(("cam-1", "cam-2", "cam-3"), "http://pyramid/detect", prefix="yard/")
    self.detector = Detector(self.config, self.pyramid, self.broker, clock=lambda: self.clock)

  async def send(self, source, *frames):
    for frame in frames:
      self.clock += 0.3
      await self.detector.ingest(source, Frame(frame, self.clock, 1600000000000, self.broker.connection))

  async def test_idle_and_a_single_change_never_call_pyramid(self):
    await self.send("cam-1", DARK, DARK, LIGHT, LIGHT, LIGHT)
    self.assertFalse(await self.detector.check_once())
    self.assertEqual(self.pyramid.calls, [])

  async def test_brief_or_tiny_changes_do_not_cross_default_fraction(self):
    frame = Image.new("L", (160, 90), color=20)
    variants = [DARK]
    for shade in (160, 230):
      frame.paste(shade, (0, 0, 8, 8))
      buffer = BytesIO()
      frame.save(buffer, format="JPEG")
      variants.append(buffer.getvalue())
    await self.send("cam-1", *variants)
    self.assertFalse(await self.detector.check_once())
    self.assertEqual(self.pyramid.calls, [])

  async def test_person_publishes_matched_event_and_exact_http_jpeg(self):
    await self.send("cam-1", DARK, LIGHT, BRIGHT)
    self.assertTrue(await self.detector.check_once())
    self.assertTrue(await self.detector.publish_once())
    self.assertEqual(self.pyramid.calls, [(BRIGHT, (160, 90))])
    (event_topic, event, _), (image_topic, image, _) = self.broker.calls
    self.assertEqual(event_topic, "yard/xiaomi/cam-1/event")
    self.assertEqual(image_topic, "yard/yaic/input/cam-1/image")
    self.assertEqual(event["event_type"], "person_detected")
    self.assertEqual(event["source"], "cam-1")
    self.assertEqual(image["device"], "cam-1")
    self.assertEqual(event["event_id"], image["event_id"])
    self.assertEqual(base64.b64decode(image["image_b64"], validate=True), BRIGHT)

  async def test_ignored_boxes_allow_retry_on_fresh_frames_in_the_same_episode(self):
    self.config = replace(self.config, ignore_boxes={"cam-2": (CAM_2_IGNORE_BOX,)})
    self.detector.config = self.config
    dark, light, bright = (jpeg(shade, size=(640, 360)) for shade in (20, 160, 230))
    await self.send("cam-2", dark, light, bright)
    for false_person, next_frame in ((FALSE_PERSON_1, dark), (FALSE_PERSON_2, light)):
      self.pyramid.result = [false_person]
      self.assertTrue(await self.detector.check_once())
      self.assertFalse(await self.detector.publish_once())
      self.clock += self.config.retry_interval
      await self.send("cam-2", next_frame)
    self.pyramid.result = [FALSE_PERSON_1, {"confidence": 0.8, "xyxy": [280, 80, 340, 220]}]
    self.assertTrue(await self.detector.check_once())
    self.assertTrue(await self.detector.publish_once())
    self.assertEqual([body for body, _ in self.pyramid.calls], [bright, dark, light])
    self.assertEqual(base64.b64decode(self.broker.calls[1][1]["image_b64"]), light)

  async def test_large_and_nearby_boxes_still_trigger_and_ignore_is_per_source(self):
    self.config = replace(self.config, ignore_boxes={"cam-2": (CAM_2_IGNORE_BOX,)})
    self.detector.config = self.config
    frames = [jpeg(shade, size=(640, 360)) for shade in (20, 160, 230)]
    cases = (
      ("cam-2", {"confidence": 0.9, "xyxy": [1, 1, 639, 359]}),
      ("cam-2", {"confidence": 0.9, "xyxy": [214, 73, 229, 105]}),
      ("cam-1", FALSE_PERSON_1),
    )
    for source, person in cases:
      with self.subTest(source=source, person=person):
        self.clock += self.config.quiet_period
        self.pyramid.result = [person]
        await self.send(source, *frames)
        self.assertTrue(await self.detector.check_once())
        self.assertTrue(await self.detector.publish_once())

  async def test_bad_stale_and_oversized_frames_cannot_trigger(self):
    for candidate in (b"bad", b"\xff\xd8" + b"x" * self.config.max_jpeg_bytes + b"\xff\xd9",
                      jpeg(230, size=(3000, 3000))):
      with self.subTest(length=len(candidate)):
        self.clock += self.config.stream_gap
        await self.send("cam-1", DARK, LIGHT, candidate)
        self.assertFalse(await self.detector.check_once())
    await self.detector.ingest("cam-2", Frame(BRIGHT, 0, 0, self.broker.connection))
    self.assertFalse(await self.detector.check_once())

  async def test_stream_gap_resets_previous_pair_count(self):
    await self.send("cam-1", DARK, LIGHT)
    self.clock += self.config.stream_gap
    await self.send("cam-1", BRIGHT, DARK)
    self.assertFalse(await self.detector.check_once())
    await self.send("cam-1", LIGHT)
    self.assertTrue(await self.detector.check_once())
    self.assertEqual(self.pyramid.calls, [(LIGHT, (160, 90))])

  async def test_result_for_disconnected_or_aged_out_frame_is_discarded(self):
    for disconnect in (True, False):
      with self.subTest(disconnect=disconnect):
        self.pyramid.started.clear()
        self.pyramid.release.clear()
        await self.send("cam-1", DARK, LIGHT, BRIGHT)
        detection = asyncio.create_task(self.detector.check_once())
        await asyncio.wait_for(self.pyramid.started.wait(), 1)
        if disconnect:
          self.broker.connection = object()
        else:
          self.clock += self.config.frame_max_age
        self.pyramid.release.set()
        self.assertTrue(await detection)
        self.assertFalse(await self.detector.publish_once())
        self.assertEqual(self.broker.calls, [])
        self.clock += self.config.quiet_period

  async def test_empty_result_retries_only_new_moving_frame_after_interval(self):
    self.pyramid.result = []
    await self.send("cam-1", DARK, LIGHT, BRIGHT)
    self.assertTrue(await self.detector.check_once())
    await self.send("cam-1", DARK)
    self.assertFalse(await self.detector.check_once())
    self.clock += self.config.retry_interval
    await self.send("cam-1", LIGHT)
    self.assertTrue(await self.detector.check_once())
    self.clock += self.config.retry_interval
    self.assertFalse(await self.detector.check_once())
    self.assertEqual([body for body, _ in self.pyramid.calls], [BRIGHT, LIGHT])

  async def test_ready_cameras_are_served_round_robin_after_service_error(self):
    self.pyramid.result = PyramidError("bad")
    await self.send("cam-1", DARK, LIGHT, BRIGHT)
    await self.send("cam-2", DARK, BRIGHT, LIGHT)
    await self.send("cam-3", DARK, BRIGHT, DARK)
    self.assertTrue(await self.detector.check_once())
    await self.send("cam-1", LIGHT, DARK, BRIGHT)
    self.assertTrue(await self.detector.check_once())
    self.assertTrue(await self.detector.check_once())
    self.assertEqual([body for body, _ in self.pyramid.calls], [BRIGHT, LIGHT, DARK])

  async def test_short_motion_survives_while_a_neighbor_uses_pyramid(self):
    self.pyramid.release.clear()
    await self.send("cam-1", DARK, LIGHT, BRIGHT)
    neighbor = asyncio.create_task(self.detector.check_once())
    await asyncio.wait_for(self.pyramid.started.wait(), 1)
    await self.send("cam-2", DARK, BRIGHT, LIGHT, LIGHT)
    for _ in range(7):
      await self.send("cam-2", LIGHT)
    self.pyramid.release.set()
    self.assertTrue(await neighbor)
    self.assertTrue(await self.detector.check_once())
    self.assertFalse(await self.detector.check_once())
    self.assertEqual([body for body, _ in self.pyramid.calls], [BRIGHT, LIGHT])

  async def test_stream_resuming_after_gap_does_not_revalidate_old_http_result(self):
    self.pyramid.release.clear()
    await self.send("cam-1", DARK, LIGHT, BRIGHT)
    detection = asyncio.create_task(self.detector.check_once())
    await asyncio.wait_for(self.pyramid.started.wait(), 1)
    self.clock += self.config.stream_gap
    await self.send("cam-1", DARK)
    self.pyramid.release.set()
    self.assertTrue(await detection)
    self.assertFalse(await self.detector.publish_once())

  async def test_continuous_motion_reports_once_until_new_episode(self):
    await self.send("cam-1", DARK, LIGHT, BRIGHT)
    self.assertTrue(await self.detector.check_once())
    self.assertTrue(await self.detector.publish_once())
    for _ in range(4):
      await self.send("cam-1", DARK, LIGHT, BRIGHT)
      self.assertFalse(await self.detector.check_once())
    self.clock += self.config.quiet_period
    await self.send("cam-1", DARK, LIGHT, BRIGHT)
    self.assertTrue(await self.detector.check_once())
    self.assertTrue(await self.detector.publish_once())
    self.assertNotEqual(self.broker.calls[0][1]["event_id"], self.broker.calls[2][1]["event_id"])

  async def test_reconnect_retries_only_unconfirmed_publication_with_same_id(self):
    self.broker.reject_image = True
    await self.send("cam-1", DARK, LIGHT, BRIGHT)
    self.assertTrue(await self.detector.check_once())
    self.assertTrue(await self.detector.publish_once())
    self.assertFalse(await self.detector.publish_once())
    self.clock += self.config.retry_interval
    self.broker.connection = object()
    self.assertTrue(await self.detector.publish_once())
    self.assertEqual([topic.rsplit("/", 1)[-1] for topic, _, _ in self.broker.calls],
                     ["event", "image", "image"])
    self.assertEqual(len({payload["event_id"] for _, payload, _ in self.broker.calls}), 1)

  async def test_pending_publication_drops_expired_frame(self):
    await self.send("cam-1", DARK, LIGHT, BRIGHT)
    self.assertTrue(await self.detector.check_once())
    self.broker.connection = None
    self.assertFalse(await self.detector.publish_once())
    self.clock += self.config.frame_max_age
    self.broker.connection = object()
    self.assertFalse(await self.detector.publish_once())
    self.assertEqual(self.broker.calls, [])


class PyramidTests(unittest.IsolatedAsyncioTestCase):
  async def asyncSetUp(self):
    self.response = PERSON
    self.delay = 0
    self.requests = []

    async def detect(request):
      self.requests.append((request.content_type, await request.read()))
      if self.delay:
        await asyncio.sleep(self.delay)
      return web.json_response(self.response)

    app = web.Application()
    app.router.add_post("/detect", detect)
    runner = web.AppRunner(app)
    await runner.setup()
    self.addAsyncCleanup(runner.cleanup)
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    port = runner.addresses[0][1]
    session = aiohttp.ClientSession()
    self.addAsyncCleanup(session.close)
    self.client = Pyramid(session, f"http://127.0.0.1:{port}/detect", timeout=0.2)

  async def test_http_sends_binary_jpeg_and_validates_boxes(self):
    self.assertEqual(await self.client.detect(BRIGHT, (160, 90)), PERSON)
    self.assertEqual(self.requests, [("image/jpeg", BRIGHT)])
    for invalid in ({"detections": []}, [{"confidence": 1.3, "xyxy": [0, 0, 1, 1]}],
                    [{"confidence": 0.6, "xyxy": [0, 0, 161, 1]}],
                    [{"confidence": 0.6, "xyxy": [0, 0, 0, 1]}]):
      with self.subTest(invalid=invalid):
        self.response = invalid
        with self.assertRaises(PyramidError):
          await self.client.detect(BRIGHT, (160, 90))

  async def test_http_timeout_has_bounded_duration(self):
    self.delay = 0.5
    with self.assertRaises(PyramidError):
      await self.client.detect(BRIGHT, (160, 90))
