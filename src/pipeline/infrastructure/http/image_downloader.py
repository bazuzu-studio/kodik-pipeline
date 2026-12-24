"""Скачивание картинок с проверкой типа, размера и целостности."""
from __future__ import annotations

import io
import random
import time
from urllib.error import HTTPError
from urllib.parse import urlparse

import urllib3

from PIL import Image, UnidentifiedImageError

POSTER_BASE_URL = ""  # если posterUrl приходит относительным путём
DEFAULT_MAX_BYTES = 10 * 1024 * 1024
MAX_PER_HOST = 3  # одновременных соединений с одним сайтом: больше — растут таймауты TLS

# Общий пул: соединения переиспользуются (без нового TLS-рукопожатия на каждый файл);
# block=True заставляет лишние потоки ждать свободное соединение.
_HTTP = urllib3.PoolManager(num_pools=20, maxsize=MAX_PER_HOST, block=True, headers={"User-Agent": "Mozilla/5.0"})


def _download_once(url: str, *, timeout: int, max_bytes: int) -> tuple[bytes, str, int, int]:
    """Одна попытка загрузки; исключения сети обрабатывает внешний retry-loop."""
    resp = _HTTP.request(
        "GET", url, preload_content=False,
        timeout=urllib3.Timeout(connect=timeout, read=timeout),
        retries=urllib3.Retry(total=None, connect=0, read=0, status=0, other=0, redirect=5),
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0 Safari/537.36",
            "Accept": "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8",
            "Accept-Language": "ru,en;q=0.9",
        },
    )
    complete = False
    try:
        if resp.status >= 400:
            raise HTTPError(url, resp.status, resp.reason or "", resp.headers, None)
        content_type = resp.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
        if not content_type.startswith("image/"):
            raise ValueError(f"Не картинка: Content-Type={content_type or 'не указан'}")
        content_length = resp.headers.get("Content-Length")
        if content_length and int(content_length) > max_bytes:
            raise ValueError(f"Изображение слишком большое: {content_length} байт > {max_bytes}")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = resp.read(min(256 * 1024, max_bytes - total + 1))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > max_bytes:
                raise ValueError(f"Изображение слишком большое: > {max_bytes} байт")
        data = b"".join(chunks)
        complete = True
    finally:
        if not complete:
            resp.close()
        resp.release_conn()

    if not data:
        raise ValueError("Сервер вернул пустое изображение")
    # Pillow is a required dependency: never accept a file based only on its
    # extension, HTTP Content-Type or a short magic-byte prefix.
    try:
        with Image.open(io.BytesIO(data)) as img:
            width, height = img.size
            fmt = (img.format or "").lower()
            img.verify()
    except (UnidentifiedImageError, OSError, ValueError) as exc:
        raise ValueError(f"Повреждённое или неподдерживаемое изображение: {exc}") from exc
    if fmt not in {"jpeg", "png", "webp", "gif", "avif", "tiff", "bmp"}:
        raise ValueError(f"Неподдерживаемый формат изображения: {fmt or 'unknown'}")
    return data, f"image/{fmt}", width, height


def download_image(url: str, retries: int = 4, timeout: int = 30, max_bytes: int = DEFAULT_MAX_BYTES) -> tuple[bytes, str, int, int]:
    """Скачивает изображение напрямую, а при сетевом сбое — через публичные image-proxy.

    Прокси нужны в частности для сетей, где TLS-соединение с shikimori.io
    сбрасывается на стороне маршрута/провайдера. Они не меняют число потоков
    и не требуют настройки DNS или сертификатов на локальной машине.
    """
    if POSTER_BASE_URL and url.startswith("/"):
        url = POSTER_BASE_URL.rstrip("/") + url

    parsed = urlparse(url)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"Неподдерживаемая схема или некорректный URL постера: {url}")
    if max_bytes <= 0:
        raise ValueError("max_bytes должен быть > 0")
    if retries < 0:
        raise ValueError("retries не может быть отрицательным")
    if timeout <= 0:
        raise ValueError("timeout должен быть > 0")

    from urllib.parse import quote

    # Сначала исходный URL. Прокси запрашиваются только после его неудачи.
    candidates = [
        ("direct", url),
        ("images.weserv.nl", "https://images.weserv.nl/?url=" + quote(url, safe="")),
        ("wsrv.nl", "https://wsrv.nl/?url=" + quote(url, safe="")),
    ]
    errors: list[str] = []
    for label, candidate in candidates:
        for attempt in range(retries + 1):
            try:
                return _download_once(candidate, timeout=timeout, max_bytes=max_bytes)
            except HTTPError as exc:
                errors.append(f"{label}: HTTP {exc.code}")
                # 404 — адрес отсутствует; прокси тоже не исправит.
                if exc.code == 404:
                    break
                # На прямом источнике 403/429/5xx пробуем прокси; на прокси — следующий.
                if 400 <= exc.code < 500 and exc.code not in {403, 429}:
                    break
            except (ValueError,):  # повреждённый/не-image ответ — не маскируем прокси
                raise
            except Exception as exc:  # noqa: BLE001 - TLS reset, timeout, DNS и разрыв потока
                errors.append(f"{label}: {type(exc).__name__}: {exc}")
            if attempt < retries:
                time.sleep(min(2 ** attempt, 8) + random.random())

    raise RuntimeError("Не удалось скачать изображение ни напрямую, ни через прокси: " + " | ".join(errors[-6:]))
