"""Сценарии получения данных из Kodik: весь каталог, онгоинги, один тайтл."""
from __future__ import annotations

import urllib.parse
from typing import Any

from config.settings import require_env
from pipeline.domain import franchise
from pipeline.domain.release_status import is_ongoing

from . import client
from .mapper import normalize_item
from pipeline.infrastructure.console import log
from pipeline.domain.report import current

# Kodik фильтрует статус разными полями: anime_status — аниме,
# all_status — остальные сериалы. Запрашиваем оба и дополнительно
# фильтруем на клиенте (если сервер проигнорирует параметр).
ONGOING_FILTER_FIELDS = ("anime_status", "all_status")


def fetch_normalized(
    *,
    token: str | None = None,
    translation_id: int | str | None = None,
    limit: int | None = None,
    delay: float | None = None,
    max_pages: int | None = None,
) -> list[dict[str, Any]]:
    records = [normalize_item(item) for item in client.iter_items(
        token=token,
        translation_id=translation_id,
        limit=limit,
        delay=delay,
        max_pages=max_pages,
    )]

    # Убираем дубли по Kodik ID.
    seen_ids: set[str] = set()
    result: list[dict[str, Any]] = []
    for rec in records:
        key = str(rec.get("kodikId") or rec.get("titleEn") or "")
        if key in seen_ids:
            continue
        seen_ids.add(key)
        result.append(rec)

    # Одинаковый shikimori_id — это один и тот же сезон: оставляем лучшую запись
    # (больше серий, свежее обновление), иначе он попал бы в БД дважды.
    result, skipped_dupes = franchise.drop_duplicate_records(result)
    for message in skipped_dupes:
        log.warning("%s", message)
        current().skip(message, "дубль записи Kodik")

    # Один и тот же тайтл у Kodik может иметь отдельную запись на каждый сезон
    # (и на каждую «часть»). Группируем только по точному kinopoisk_id/imdb_id.
    groups: dict[str, list[dict[str, Any]]] = {}
    standalone: list[dict[str, Any]] = []
    for rec in result:
        if rec.get("type") != "series":
            standalone.append(rec)
            continue
        key = None
        if rec.get("kinopoiskId"):
            key = f"kp:{rec['kinopoiskId']}"
        elif rec.get("imdbId"):
            key = f"imdb:{rec['imdbId']}"
        if key:
            groups.setdefault(key, []).append(rec)
        else:
            standalone.append(rec)

    grouped: list[dict[str, Any]] = list(standalone)
    for group_key, items in groups.items():
        # Значение для content.franchise_id. Должно совпадать с тем, что миграция
        # CMS проставила существующим записям (= голый kinopoisk_id), иначе сезоны
        # одной франшизы разъедутся по разным идентификаторам. Ключ группировки
        # с префиксом (kp:/imdb:) нужен только внутри этой функции.
        franchise_id = group_key.split(":", 1)[1]

        kept, skipped = franchise.drop_duplicate_records(items)
        for message in skipped:
            log.warning("франшиза %s: %s", franchise_id, message)
            current().skip(message, "дубль записи Kodik")
        items[:] = kept

        if len(items) == 1:
            # Единственная запись франшизы: настоящие номера сезонов Kodik не трогаем.
            franchise.number_standalone(items[0])
            items[0]["franchiseId"] = franchise_id
            grouped.append(items[0])
            continue

        for rec in franchise.assign_franchise_numbers(items):
            rec["franchiseId"] = franchise_id
            grouped.append(rec)

    for rec in standalone:
        if rec.get("type") == "series":
            franchise.number_standalone(rec)

    # Названия сезонов франшизы различаем суффиксом (S2, S3 Part 2): первый
    # сезон сохраняет базовое имя. Slug — тот же суффикс в нижнем регистре.
    for franchise_items in groups.values():
        if len(franchise_items) <= 1:
            continue
        for rec in franchise_items:
            suffix = franchise.title_suffix(rec)
            if suffix:
                rec["titleEn"] = f"{rec['titleEn']}{suffix}"
                rec["slug"] = f"{rec['slug']}{franchise.slug_suffix(rec)}"

    # На случай двух разных Kodik-записей с одинаковым titleEn (например,
    # фильмы с одинаковым названием) гарантируем уникальный slug/title.
    used_titles: dict[str, int] = {}
    for rec in grouped:
        base_title = rec["titleEn"]
        count = used_titles.get(base_title, 0) + 1
        used_titles[base_title] = count
        if count > 1:
            rec["titleEn"] = f"{base_title} #{count}"
            rec["slug"] = f"{rec['slug']}-{count}"

    return grouped


def fetch_ongoing(
    *,
    token: str | None = None,
    translation_id: int | str | None = None,
    limit: int | None = None,
    delay: float | None = None,
    max_pages: int | None = None,
) -> list[dict[str, Any]]:
    """Все сериалы со статусом ongoing (с сезонами и ссылками на серии).

    Франшизы здесь НЕ группируются: у записи остаётся kodikId, по которому
    update-ongoing находит уже загруженный content. Фильтр по статусу
    дублируется на клиенте, поэтому лишние записи не попадут в результат,
    даже если Kodik проигнорирует серверный фильтр.
    """
    found: dict[str, dict[str, Any]] = {}
    for field in ONGOING_FILTER_FIELDS:
        log.info("Онгоинги: запрос с %s=ongoing", field)
        for item in client.iter_items(
            token=token,
            translation_id=translation_id,
            limit=limit,
            delay=delay,
            max_pages=max_pages,
            extra_params={field: "ongoing"},
        ):
            rec = normalize_item(item)
            if rec.get("type") != "series" or not is_ongoing(rec.get("status")):
                continue
            key = str(rec.get("kodikId") or "")
            if key:
                found.setdefault(key, rec)
    return list(found.values())


def fetch_by_kodik_id(
    kodik_id: str,
    *,
    token: str | None = None,
) -> dict[str, Any] | None:
    """Одна запись по Kodik ID через /search (или None, если не найдена).

    Нужна, чтобы узнать актуальный статус тайтла, который пропал из списка
    онгоингов (обычно — сериал завершился).
    """
    token = token or require_env("KODIK_TOKEN")
    params = {
        "token": token,
        "id": kodik_id,
        "with_episodes": "true",
        "with_material_data": "true",
        "limit": 5,
    }
    payload = client.request_url(f"{client.SEARCH_URL}?{urllib.parse.urlencode(params)}")
    for item in payload.get("results") or []:
        if isinstance(item, dict) and str(item.get("id")) == str(kodik_id):
            return normalize_item(item)
    return None


def fetch_by_shikimori_id(
    shikimori_id: str,
    *,
    token: str | None = None,
) -> list[dict[str, Any]]:
    """Все записи Kodik одного тайтла (по записи на озвучку) через /search?shikimori_id=…

    В отличие от /list с translation_id, один запрос возвращает сразу все озвучки тайтла —
    на этом построен `sync-dubs --by-title`. Озвучка записи — rec["translation"]["id"].
    Возвращаются только сериалы (type == "series").
    """
    token = token or require_env("KODIK_TOKEN")
    params = {
        "token": token,
        "shikimori_id": shikimori_id,
        "with_episodes": "true",
        "with_material_data": "true",
        "limit": 100,
    }
    payload = client.request_url(f"{client.SEARCH_URL}?{urllib.parse.urlencode(params)}")
    results = payload.get("results") or []
    if not isinstance(results, list):
        raise RuntimeError("Kodik API: поле results имеет неожиданный тип")
    records: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in results:
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("id") or "")
        if item_id and item_id in seen:
            continue
        seen.add(item_id)
        rec = normalize_item(item)
        if rec.get("type") == "series":
            records.append(rec)
    return records
