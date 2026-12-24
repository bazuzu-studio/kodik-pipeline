"""Преобразование записи Kodik API в формат загрузчика."""
from __future__ import annotations

from typing import Any

from pipeline.domain.release_status import normalize_status
from pipeline.domain.text import slugify


def _pick_genres(md: dict[str, Any]) -> list[str]:
    raw = md.get("anime_genres") or md.get("genres") or []
    if not isinstance(raw, list):
        return []

    result: list[str] = []
    seen: set[str] = set()
    for item in raw:
        if isinstance(item, str):
            title = item.strip()
        elif isinstance(item, dict):
            title = str(item.get("title") or item.get("name") or "").strip()
        else:
            continue
        if title and title.casefold() not in seen:
            seen.add(title.casefold())
            result.append(title)
    return result


def _normalize_link(link: Any) -> str | None:
    if not link:
        return None
    value = str(link).strip()
    return "https:" + value if value.startswith("//") else value


def _episodes_for_season(season_info: dict[str, Any]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    eps = season_info.get("episodes") or {}
    if not isinstance(eps, dict):
        return result
    for number, link in eps.items():
        try:
            number_int = int(number)
        except (TypeError, ValueError):
            continue
        result.append({"number": number_int, "playerLink": _normalize_link(link)})
    return sorted(result, key=lambda x: x["number"])


def _seasons(item: dict[str, Any]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    seasons = item.get("seasons") or {}
    if not isinstance(seasons, dict):
        return result
    for season_number_raw, season_info in seasons.items():
        if not isinstance(season_info, dict):
            continue
        try:
            season_number = int(season_number_raw)
        except (TypeError, ValueError):
            continue
        result.append({
            "seasonNumber": season_number,
            "kodikId": item.get("id"),
            "link": _normalize_link(season_info.get("link")),
            "shikimoriId": str(item.get("shikimori_id") or ""),
            "title": item.get("title") or "",
            "releaseYear": item.get("year"),
            "episodes": _episodes_for_season(season_info),
        })
    return sorted(result, key=lambda x: x["seasonNumber"])


def _content_type(item: dict[str, Any], md: dict[str, Any]) -> str:
    raw = str(item.get("type") or md.get("type") or "").lower()
    if "movie" in raw:
        return "movie"
    if "serial" in raw or "series" in raw:
        return "series"
    # Kodik anime-serial обычно имеет seasons.
    return "series" if item.get("seasons") else "movie"


def normalize_item(item: dict[str, Any]) -> dict[str, Any]:
    """Преобразует одну запись Kodik API в формат load.py."""
    md = item.get("material_data") or {}
    if not isinstance(md, dict):
        md = {}

    title_ru = md.get("title") or item.get("title") or item.get("title_orig") or "Без названия"
    title_en = (
        md.get("title_en")
        or md.get("titleEn")
        or item.get("title_en")
        or item.get("title_orig")
        or item.get("title")
        or f"kodik-{item.get('id')}"
    )
    slug = (
        md.get("slug")
        or item.get("slug")
        or slugify(str(title_en))
    )
    if not slug or slug == "unknown":
        slug = f"kodik-{item.get('id') or 'unknown'}"

    content_type = _content_type(item, md)
    record: dict[str, Any] = {
        "id": item.get("id"),
        "titleEn": str(title_en),
        "titleRu": str(title_ru),
        "slug": str(slug),
        "kodikId": item.get("id"),
        "type": content_type,
        "originalTitle": item.get("title_orig"),
        "description": md.get("anime_description") or md.get("description"),
        "releaseYear": md.get("year") or item.get("year"),
        "rating": _rating(md),
        "posterUrl": md.get("anime_poster_url") or md.get("poster_url"),
        "shikimoriId": item.get("shikimori_id") or md.get("shikimori_id"),
        "kinopoiskId": item.get("kinopoisk_id") or md.get("kinopoisk_id"),
        "imdbId": item.get("imdb_id") or md.get("imdb_id"),
        "genres": _pick_genres(md),
        "screenshots": md.get("screenshots") or item.get("screenshots") or [],
        # Ниже — поля из material_data. В БД пишутся minimalAge (age_rating)
        # и status (release_status, если такая колонка есть — см. status.py);
        # остальные пока используются только внутри пайплайна.
        "status": normalize_status(md.get("anime_status") or md.get("all_status")),
        "episodesTotal": md.get("episodes_total"),
        "episodesAired": md.get("episodes_aired"),
        "minimalAge": md.get("minimal_age"),
        "ratingMpaa": md.get("rating_mpaa"),
        "airedAt": md.get("aired_at"),
        "releasedAt": md.get("released_at"),
        "nextEpisodeAt": md.get("next_episode_at"),
        "quality": item.get("quality"),
        "translation": item.get("translation") or {},
        "worldArtLink": item.get("worldart_link"),
        "createdAt": item.get("created_at"),
        "updatedAt": item.get("updated_at"),
    }

    if content_type == "movie":
        duration = md.get("duration")
        try:
            record["duration"] = int(duration) if duration not in (None, "") else None
        except (TypeError, ValueError):
            record["duration"] = None
        # Прямая ссылка на плеер для фильма — у Kodik лежит в корневом
        # поле `link` (для сериалов ссылка на плеер берётся по-другому:
        # отдельно на каждый эпизод внутри seasons, см. _episodes_for_season).
        record["playerLink"] = _normalize_link(item.get("link"))
    else:
        record["seasons"] = _seasons(item)
        record["lastSeason"] = item.get("last_season")
        record["lastEpisode"] = item.get("last_episode")
        record["episodesCount"] = item.get("episodes_count")

    return record


def _rating(md: dict[str, Any]) -> float | None:
    value = md.get("shikimori_rating")
    if value in (None, ""):
        return None
    try:
        number = float(str(value).replace(",", "."))
    except (TypeError, ValueError):
        return None
    return round(number, 1) if number > 0 else None
