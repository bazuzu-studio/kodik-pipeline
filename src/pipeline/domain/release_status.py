"""Статус выхода тайтла (онгоинг / вышел / анонс) — без обращения к БД."""
from __future__ import annotations

from typing import Any

ONGOING = "ongoing"
RELEASED = "released"
ANONS = "anons"

_ALIASES = {
    ONGOING: {"ongoing", "онгоинг", "выходит"},
    RELEASED: {"released", "вышел", "вышло", "завершён", "завершен"},
    ANONS: {"anons", "announced", "анонс"},
}
_LOOKUP = {alias: canon for canon, aliases in _ALIASES.items() for alias in aliases}


KNOWN_STATUSES = frozenset({ONGOING, RELEASED, ANONS})


def normalize_status(value: Any) -> str | None:
    """Приводит статус Kodik к ongoing / released / anons.

    Неизвестное значение -> None: колонка в CMS — enum из этих трёх
    значений, и любое другое значение уронило бы запись целиком.
    """
    if value in (None, ""):
        return None
    return _LOOKUP.get(str(value).strip().casefold())


def is_ongoing(value: Any) -> bool:
    return normalize_status(value) == ONGOING
