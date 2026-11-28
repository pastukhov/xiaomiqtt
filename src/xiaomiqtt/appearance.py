"""Check person candidates against close-up examples of recurring false detections."""

from io import BytesIO
from pathlib import Path

from PIL import Image, ImageChops, ImageOps, ImageStat


def descriptor(image):
  return image.convert("RGB").resize((12, 24), Image.Resampling.BILINEAR)


class NegativeExamples:
  def __init__(self, directory: Path):
    files = sorted(directory.glob("*.png"))
    if not 1 <= len(files) <= 64:
      raise ValueError("A negative example directory must contain 1–64 PNG crops")
    self.examples = []
    for path in files:
      with Image.open(path, formats=("PNG",)) as image:
        sample = descriptor(image)
      self.examples.extend((sample, ImageOps.mirror(sample)))

  def matches(self, image, box):
    left, top, right, bottom = box
    dx = max(1, round((right - left) * 0.05))
    # Mean absolute RGB difference, in 8-bit intensity units. A close
    # appearance match is required before suppressing a person candidate.
    # The detector can move a tight box by one or two pixels between frames.
    for shift in (0, -dx, dx):
      target = descriptor(image.crop((left + shift, top, right + shift, bottom)))
      for example in self.examples:
        difference = ImageStat.Stat(ImageChops.difference(target, example))
        if sum(difference.mean) / 3 <= 22:
          return True
    return False

  async def contains_person(self, jpeg, boxes, pyramid):
    with Image.open(BytesIO(jpeg), formats=("JPEG",)) as image:
      if any(not self.matches(image, box["xyxy"]) for box in boxes):
        return True
      # A shrub and a nearby person can merge in the wide view. Recheck the
      # strongest candidate's surroundings at higher scale before dropping it.
      left, top, right, bottom = max(boxes, key=lambda box: box["confidence"])["xyxy"]
      side = max(1, round(3 * max(right - left, bottom - top)))
      x = max(0, int((left + right - side) // 2))
      y = max(0, int((top + bottom - side) // 2))
      region = image.crop((x, y, min(image.width, x + side), min(image.height, y + side)))
      size = (640, 640)
      zoom = BytesIO()
      region.resize(size, Image.Resampling.BICUBIC).save(zoom, "JPEG", quality=92)
      for box in await pyramid.detect(zoom.getvalue(), size):
        # Zooming creates extra low-confidence detections on edges and foliage.
        if box["confidence"] < 0.65:
          continue
        l, t, r, b = box["xyxy"]
        # Compare the original pixels, without upsampling artifacts.
        mapped = (round(l * region.width / 640), round(t * region.height / 640),
                  round(r * region.width / 640),
                  round(b * region.height / 640))
        if mapped[2] > mapped[0] and mapped[3] > mapped[1] and not self.matches(region, mapped):
          return True
    return False
