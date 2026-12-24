"""Статус выхода тайтла (онгоинг / вышел / анонс).

Kodik отдаёт его в material_data.anime_status (аниме) или
material_data.all_status (остальные сериалы). Это НЕ content.status —
тот служебный (draft/published) и принадлежит Payload.

Хранится в content.release_status (поле releaseStatus в CMS, enum
anons/ongoing/released; имя колонки можно поменять через
RELEASE_STATUS_COLUMN) и в _content_v.version_release_status. Колонки
создаёт миграция CMS. Если их нет — пайплайн работает как раньше и просто
не пишет статус.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass

from pipeline.domain.release_status import KNOWN_STATUSES
from pipeline.infrastructure.database.connection import table_columns
_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


def status_column() -> str:
    name = os.environ.get("RELEASE_STATUS_COLUMN", "").strip() or "release_status"
    if not _IDENT_RE.match(name):
        raise SystemExit(f"Ошибка: RELEASE_STATUS_COLUMN={name!r} — недопустимое имя колонки")
    return name


@dataclass(frozen=True)
class StatusSupport:
    column: str
    content: bool  # есть колонка в content
    version: bool  # есть version_<колонка> в _content_v

    @property
    def version_column(self) -> str:
        return f"version_{self.column}"


def detect_status_support(cur) -> StatusSupport:
    column = status_column()
    content_cols = table_columns(cur, "content")
    version_cols = table_columns(cur, "_content_v")
    return StatusSupport(
        column=column,
        content=column in content_cols,
        version=f"version_{column}" in version_cols,
    )


def set_release_status(cur, content_id: int, status: str | None, support: StatusSupport) -> bool:
    """Пишет статус в content (+ версии). True, если значение в content изменилось."""
    if status not in KNOWN_STATUSES or not support.content:
        return False
    # Имена колонок проверены регуляркой в status_column() — интерполяция безопасна.
    cur.execute(
        f"UPDATE content SET {support.column} = %s WHERE id = %s "
        f"AND {support.column} IS DISTINCT FROM %s",
        (status, content_id, status),
    )
    changed = cur.rowcount > 0
    if support.version:
        cur.execute(
            f"UPDATE _content_v SET {support.version_column} = %s WHERE parent_id = %s",
            (status, content_id),
        )
    return changed
