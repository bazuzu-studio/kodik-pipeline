"""SQL для команды check. Только SELECT; агрегации — на стороне БД.

Колонок и таблиц может не быть (миграция CMS не применена) — каждый вызывающий
сначала спрашивает Schema.has().
"""
from __future__ import annotations

from typing import Any, Iterator

PAGE = 5000


class Db:
    def __init__(self, conn):
        self.conn = conn
        self.columns: dict[str, set[str]] = {}
        for table, column in self.rows(
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'public'"
        ):
            self.columns.setdefault(table, set()).add(column)

    def has(self, table: str, *columns: str) -> bool:
        found = self.columns.get(table)
        return found is not None and set(columns) <= found

    def rows(self, sql: str, params: Any = None) -> list[tuple]:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def one(self, sql: str, params: Any = None) -> Any:
        return self.rows(sql, params)[0][0]

    def count(self, table: str, where: str = "true", params: Any = None) -> int:
        return self.one(f"SELECT count(*) FROM {table} WHERE {where}", params)

    def paged(self, table: str, columns: list[str]) -> Iterator[tuple]:
        """Keyset-пагинация по id."""
        last = 0
        while True:
            page = self.rows(
                f"SELECT id, {', '.join(columns)} FROM {table} WHERE id > %s ORDER BY id LIMIT {PAGE}", (last,))
            if not page:
                return
            yield from page
            last = page[-1][0]


def blank(column: str) -> str:
    return f"({column} IS NULL OR btrim({column}::text) = '')"


def dangling(child: str, column: str, parent: str, *, required: bool = False) -> str:
    """WHERE для таблицы child c: ссылка на несуществующую строку parent."""
    missing = f"(c.{column} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {parent} p WHERE p.id = c.{column}))"
    return f"(c.{column} IS NULL OR {missing})" if required else missing
