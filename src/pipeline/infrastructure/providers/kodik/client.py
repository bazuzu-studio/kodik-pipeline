"""HTTP-клиент Kodik API: запросы, повторы и пагинация."""
from __future__ import annotations

import http.client
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Iterator

from config.settings import kodik_delay, kodik_limit, kodik_retries, kodik_timeout, require_env
from pipeline.infrastructure.console import log, progress

API_URL = "https://kodik-api.com/list"
SEARCH_URL = "https://kodik-api.com/search"
USER_AGENT = "kodik-pipeline/2.2"


def request_url(url: str, timeout: int | None = None, retries: int | None = None) -> dict[str, Any]:
    """GET JSON по готовому URL. Kodik /list пагинируется через поле `next`."""
    timeout = kodik_timeout() if timeout is None else timeout
    retries = kodik_retries() if retries is None else retries
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("Kodik API вернул не JSON object")
            if payload.get("error"):
                # Иначе ошибка (например, неверный токен) выглядела бы как пустой каталог.
                raise RuntimeError(f"Kodik API: {payload['error']}")
            return payload
        except urllib.error.HTTPError as exc:
            body = ""
            try:
                body = exc.read().decode("utf-8", errors="replace")[:1000]
            except Exception:
                pass
            last_error = exc
            if exc.code not in (429, 500, 502, 503, 504):
                detail = f": {body}" if body else ""
                raise RuntimeError(f"Kodik API HTTP {exc.code}{detail}") from exc
            if attempt == retries:
                break
            wait = min(30, 2 ** (attempt - 1))
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            try:
                retry_wait = max(0, float(retry_after)) if retry_after else wait
            except ValueError:
                retry_wait = wait
            retry_wait = min(30, retry_wait)
            log.warning("API HTTP %s; повтор через %gс", exc.code, retry_wait)
            time.sleep(retry_wait)
        except (OSError, http.client.HTTPException, ValueError) as exc:
            # OSError включает URLError и таймауты, HTTPException — обрыв во время чтения.
            last_error = exc
            if attempt == retries:
                break
            wait = min(30, 2 ** (attempt - 1))
            log.warning("API ошибка: %s; повтор через %sс", exc, wait)
            time.sleep(wait)

    raise RuntimeError(f"Не удалось получить Kodik API после {retries} попыток: {last_error}")


def iter_items(
    *,
    token: str | None = None,
    translation_id: int | str | None = None,
    limit: int | None = None,
    delay: float | None = None,
    max_pages: int | None = None,
    extra_params: dict[str, Any] | None = None,
) -> Iterator[dict[str, Any]]:
    """Потоково отдаёт все results из /list.

    extra_params — дополнительные фильтры Kodik (например anime_status).

    ВАЖНО: Kodik /list не использует параметр `page` для пагинации.
    После первой страницы API возвращает URL следующей страницы в поле `next`;
    именно этот URL нужно запрашивать дальше.
    """
    token = token or require_env("KODIK_TOKEN")
    translation_id = translation_id or os.getenv("KODIK_TRANSLATION_ID", "609")
    limit = kodik_limit() if limit is None else limit
    delay = kodik_delay() if delay is None else delay
    if not 1 <= limit <= 1000:
        raise ValueError("limit должен быть в диапазоне 1..1000")
    if delay < 0:
        raise ValueError("delay не может быть отрицательным")

    params = {
        "token": token,
        "with_episodes": "true",
        "with_material_data": "true",
        "translation_id": translation_id,
        "limit": limit,
    }
    for key, value in (extra_params or {}).items():
        if value is not None:
            params[key] = value
    url: str | None = API_URL + "?" + urllib.parse.urlencode(params)
    page_number = 0
    seen_ids: set[str] = set()
    seen_pages: set[str] = set()

    label = f"Kodik /list t={translation_id}"
    with progress(label) as bar:
        while url:
            if max_pages is not None and page_number >= max_pages:
                return

            if url in seen_pages:
                raise RuntimeError("Kodik API вернул зацикленную пагинацию (next указывает на уже посещённый URL)")
            seen_pages.add(url)
            page_number += 1
            payload = request_url(url)
            results = payload.get("results") or []
            if not isinstance(results, list):
                raise RuntimeError("Kodik API: поле results имеет неожиданный тип")
            if isinstance(payload.get("total"), int) and max_pages is None:
                bar.set_total(payload["total"])

            if not results:
                return

            added = 0
            for item in results:
                if not isinstance(item, dict):
                    continue
                item_id = str(item.get("id") or "")
                if item_id and item_id in seen_ids:
                    continue
                if item_id:
                    seen_ids.add(item_id)
                added += 1
                yield item

            bar.advance(len(results))
            log.info("API page=%s: получено %s, новых %s", page_number, len(results), added)

            next_url = payload.get("next_page") or payload.get("next")
            if not next_url:
                return
            if not isinstance(next_url, str):
                return
            url = urllib.parse.urljoin(API_URL, next_url)

            if delay:
                time.sleep(delay)
