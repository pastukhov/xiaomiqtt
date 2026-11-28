"""Recover Xiaomi authorization using the supported account QR flow."""

import json
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp

from .camera import atomic_write
from .protocol.errors import AuthenticationError

ACCOUNT = "https://account.xiaomi.com"
QR_HOSTS = {"account.xiaomi.com", "eu.lp.account.xiaomi.com"}


def check_url(value: str) -> str:
  url = urlsplit(value) if isinstance(value, str) else None
  if url is None or url.scheme != "https" or url.hostname not in QR_HOSTS or url.username:
    raise AuthenticationError("Xiaomi QR service returned an unexpected location")
  return value


async def body(session, url: str, timeout: int, *, params=None) -> bytes:
  async with session.get(
    url, params=params, allow_redirects=False, timeout=aiohttp.ClientTimeout(total=timeout),
  ) as response:
    if response.status != 200:
      raise AuthenticationError(f"Xiaomi QR service HTTP {response.status}")
    result = bytearray()
    async for chunk in response.content.iter_chunked(32 * 1024):
      result.extend(chunk)
      if len(result) > 256 * 1024:
        raise AuthenticationError("Xiaomi QR service response exceeds size limit")
    return bytes(result)


async def login(session: aiohttp.ClientSession, credentials: Path, qr_image: Path) -> None:
  if qr_image.resolve() == credentials.resolve():
    raise ValueError("QR image and credentials must be different files")
  try:
    initial = await body(session, f"{ACCOUNT}/longPolling/loginUrl", 12, params={
      "sid": "xiaomiio", "_qrsize": 300, "callback": "https://sts.api.io.mi.com/sts", "_json": "true",
    })
    result = json.loads(initial.removeprefix(b"&&&START&&&"))
    qr_url = check_url(result["qr"])
    polling_url = check_url(result["lp"])
    png = await body(session, qr_url, 12)
    if not png.startswith(b"\x89PNG\r\n\x1a\n"):
      raise AuthenticationError("Xiaomi QR service did not return a PNG")
    atomic_write(qr_image, png)
    print(f"Open {qr_image.resolve()} and scan the QR code in Xiaomi Home.", flush=True)
    try:
      response = await body(session, polling_url, 310)
      account = json.loads(response.removeprefix(b"&&&START&&&"))
      saved = {"userId": account["userId"], "passToken": account["passToken"]}
      if not all(saved.values()):
        raise AuthenticationError("Xiaomi QR sign-in was not confirmed")
      atomic_write(credentials, json.dumps(saved, separators=(",", ":")).encode())
    finally:
      qr_image.unlink(missing_ok=True)
  except (aiohttp.ClientError, TimeoutError, ValueError, TypeError, KeyError):
    raise AuthenticationError("Xiaomi QR sign-in failed or expired") from None
